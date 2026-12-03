"""External HTTPS checks for D-Map and Telegram incident notifications."""

import json
import logging
import os
import re
import socket
import ssl
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from html import escape
from http.client import HTTPException
from pathlib import Path
from secrets import compare_digest
from string import Template
from threading import Thread
from urllib.error import HTTPError, URLError
from urllib.request import HTTPRedirectHandler, Request, build_opener

from redis import Redis
from redis.backoff import NoBackoff
from redis.exceptions import LockError, LockNotOwnedError, RedisError
from redis.retry import Retry

import recurring_check

ORIGIN = "https://map.dalazareva.ru"
CHECK_TARGETS = {
    "/map/": "Карта",
    "/map/account/": "Личный кабинет",
    "/map/cabinet/": "Админка",
    "/map/health": "API",
}
LEGACY_TARGETS = ("/map/", "/map/cabinet/", "/map/health")
STATE_KEY = "dmap:uptime:v1:state"
LOCK_KEY = "dmap:uptime:v1:lock"
MIN_CHECK_INTERVAL = 60
SCHEDULE_INTERVAL = 120
ALERT_AFTER_SECONDS = 10 * 60
FAILURES_BEFORE_ALERT = 1 + ALERT_AFTER_SECONDS // SCHEDULE_INTERVAL
HEALTHY_CHECKS_BEFORE_RECOVERY = 2
MAX_STREAK_GAP = SCHEDULE_INTERVAL + MIN_CHECK_INTERVAL
REPORT_DAYS = 30
MAX_INCIDENTS = 100
MAX_CHANGES_PER_INCIDENT = 16
STALE_AFTER = 2 * SCHEDULE_INTERVAL + MIN_CHECK_INTERVAL
PROBE_TIMEOUT = 20
TELEGRAM_TIMEOUT = 5
RECURRING_STATUS_TIMEOUT = 5
RECURRING_STATUS_PATH = '/api/operations/robokassa-cycle'
LOG = logging.getLogger("gunicorn.error")
MOSCOW = timezone(timedelta(hours=3))
DASHBOARD = Template(Path(__file__).with_name("dashboard.html").read_text(encoding="utf-8"))


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def response_error(path, response):
    if response.status != 200:
        return f"HTTP {response.status}"
    content_type = response.headers.get_content_type()
    if path == "/map/health":
        if content_type != "application/json":
            return "неожиданный формат ответа API"
        data = json.loads(response.read(4096))
        if (
            not isinstance(data, dict)
            or data.get("ok") is not True
            or not re.fullmatch(r"[0-9a-f]{40}", str(data.get("release", "")))
        ):
            return "API не подтвердил работоспособность"
    elif content_type != "text/html" or not response.read(1024).lstrip().lower().startswith(
        (b"<!doctype html", b"<html")
    ):
        return "получен ответ другого формата"
    return None


def probe(path):
    req = Request(ORIGIN + path, headers={"User-Agent": "D-Map-Uptime/1.0"})
    started = time.monotonic()
    http_status = None
    try:
        with build_opener(NoRedirect()).open(req, timeout=PROBE_TIMEOUT) as response:
            http_status = response.status
            failure = response_error(path, response)
    except HTTPError as error:
        http_status = error.code
        failure = f"HTTP {http_status}"
        error.close()
    except (URLError, OSError, HTTPException) as error:
        reason = error.reason if isinstance(error, URLError) else error
        if isinstance(reason, socket.gaierror):
            failure = "ошибка DNS"
        elif isinstance(reason, ssl.SSLError):
            failure = "ошибка TLS"
        elif isinstance(reason, TimeoutError):
            failure = "тайм-аут"
        else:
            failure = "ошибка соединения"
    except (UnicodeError, ValueError):
        failure = "некорректный ответ API"
    elapsed_ms = round((time.monotonic() - started) * 1000)
    if failure is None and elapsed_ms > PROBE_TIMEOUT * 1000:
        failure = "медленный ответ"
    return {"http_status": http_status, "elapsed_ms": elapsed_ms, "error": failure}


def check_targets():
    with ThreadPoolExecutor(max_workers=len(CHECK_TARGETS)) as executor:
        return dict(zip(CHECK_TARGETS, executor.map(probe, CHECK_TARGETS)))


def read_recurring_status(token):
    req = Request(ORIGIN + RECURRING_STATUS_PATH, headers={
        'Authorization': 'Bearer ' + token, 'User-Agent': 'D-Map-Uptime/1.0', 'Cache-Control': 'no-cache',
    })
    try:
        with build_opener(NoRedirect()).open(req, timeout=RECURRING_STATUS_TIMEOUT) as response:
            if response.status == 200 and response.headers.get_content_type() == 'application/json':
                data = response.read(1025)
                if len(data) <= 1024:
                    return json.loads(data)
    except HTTPError as error:
        error.close()
    except (OSError, HTTPException, ValueError):
        pass
    return None


def measurement_text(sample):
    parts = []
    code = sample["http_status"]
    error = sample["error"]
    if code is not None and error != f"HTTP {code}":
        parts.append(f"HTTP {code}")
    if error:
        parts.append(error)
    elapsed = sample["elapsed_ms"]
    duration = f"{elapsed / 1000:.1f} с".replace(".", ",") if elapsed >= 1000 else f"{elapsed} мс"
    parts.append(duration)
    return " · ".join(parts)


class TelegramError(RuntimeError):
    """Telegram rejected a request or could not be reached."""


class TelegramRateLimited(TelegramError):
    def __init__(self, retry_after):
        super().__init__('Telegram HTTP 429')
        self.retry_after = retry_after


def rate_limit_delay(data, retry_header=''):
    parameters = data.get('parameters') if isinstance(data, dict) else None
    seconds = parameters.get('retry_after') if isinstance(parameters, dict) else None
    header_seconds = 0
    if re.fullmatch(r'[0-9]{1,10}', retry_header):
        header_seconds = int(retry_header)
    elif retry_header:
        try:
            until = parsedate_to_datetime(retry_header)
            until = until if until.tzinfo else until.replace(tzinfo=timezone.utc)
            header_seconds = max(0, int(until.timestamp() - time.time()))
        except (ValueError, OverflowError, OSError):
            pass
    body_seconds = seconds if type(seconds) is int and seconds > 0 else 0
    return max(header_seconds, body_seconds) or SCHEDULE_INTERVAL


def telegram(token, method, payload):
    req = Request(
        f"https://api.telegram.org/bot{token}/{method}",
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json"},
    )
    try:
        with build_opener(NoRedirect()).open(req, timeout=TELEGRAM_TIMEOUT) as response:
            result = json.load(response)
    except HTTPError as error:
        try:
            if error.code == 429:
                try:
                    result = json.loads(error.read(4096))
                except (OSError, ValueError, HTTPException):
                    result = None
                raise TelegramRateLimited(rate_limit_delay(result, (error.headers or {}).get('Retry-After', ''))) from None
        finally:
            error.close()
        raise TelegramError(f"Telegram HTTP {error.code}") from None
    except (OSError, ValueError, HTTPException):
        raise TelegramError("Telegram недоступен или вернул некорректный ответ") from None
    if isinstance(result, dict) and result.get('ok') is False and result.get('error_code') == 429:
        raise TelegramRateLimited(rate_limit_delay(result))
    if not isinstance(result, dict) or result.get("ok") is not True or "result" not in result:
        raise TelegramError("Telegram отклонил запрос")
    return result["result"]


def send_alert(chat_ids, notify, message, on_delivery=None):
    error = None
    for chat_id in chat_ids:
        try:
            notify(chat_id, message)
        except TelegramError as exc:
            error = exc
        else:
            if on_delivery is not None:
                on_delivery(chat_id)
    if error is not None:
        raise error


def report_data(state, now):
    today = datetime.fromtimestamp(now, MOSCOW).date()
    first_day = today - timedelta(days=REPORT_DAYS - 1)
    first_timestamp = datetime.combine(first_day, datetime.min.time(), MOSCOW).timestamp()
    days = {day: counts for day, counts in state.get("report_days", {}).items() if day >= first_day.isoformat()}
    incidents = [
        incident for incident in state.get("incidents", [])
        if incident["recovered_at"] is None or incident["recovered_at"] >= first_timestamp
    ]
    return days, incidents[-MAX_INCIDENTS:]


def record_check(state, now, errors):
    days, incidents = report_data(state, now)
    day = datetime.fromtimestamp(now, MOSCOW).date().isoformat()
    counts = days.setdefault(day, {"total": 0, "failed": 0})
    counts["total"] += 1
    counts["failed"] += bool(errors)

    active = incidents[-1] if incidents and incidents[-1]["recovered_at"] is None else None
    if active is not None and "changes" not in active and state.get("errors"):
        # A v1 incident still has the last actual failure in the current snapshot.
        previous = state.get("checked_at", 0)
        if active["started_at"] <= previous < now:
            active["changes"] = [{"at": previous, "last_at": previous, "checks": 1, "errors": state["errors"]}]
    if errors:
        if active is None:
            active = {"started_at": now, "recovered_at": None, "targets": []}
            incidents.append(active)
        # Older deployments index this list with the original three paths.
        affected = set(active["targets"]) | set(active.get("extra_targets", ())) | errors.keys()
        active["targets"] = [path for path in LEGACY_TARGETS if path in affected]
        active["extra_targets"] = [path for path in CHECK_TARGETS if path not in LEGACY_TARGETS and path in affected]
        changes = active.setdefault("changes", [])
        if not changes or changes[-1]["errors"] != errors:
            changes.append({"at": now, "last_at": now, "checks": 1, "errors": errors})
            if len(changes) > MAX_CHANGES_PER_INCIDENT:
                # Preserve the first observation and the most recent changes.
                del changes[1]
                active["omitted_changes"] = active.get("omitted_changes", 0) + 1
        else:
            changes[-1]["last_at"] = now
            changes[-1]["checks"] += 1
    elif active is not None:
        active["recovered_at"] = now

    state.update(report_days=days, incidents=incidents[-MAX_INCIDENTS:])


def update_alert_streaks(state, now, errors):
    previous_at = state.get("streaks_at")
    # Only observations made under this policy, without a gap, can confirm an alert.
    adjacent = (
        previous_at is not None
        and previous_at == state.get("checked_at")
        and 0 < now - previous_at <= MAX_STREAK_GAP
    )
    previous = state.get("failure_streaks", {}) if adjacent else {}
    streaks = {}
    for path in errors:
        prior = previous.get(path, {})
        streaks[path] = {"since": prior.get("since", now), "checks": prior.get("checks", 0) + 1}
    healthy_checks = state.get("healthy_checks", 0) if adjacent else 0
    state.update(
        streaks_at=now,
        failure_streaks=streaks,
        healthy_checks=0 if errors else min(healthy_checks + 1, HEALTHY_CHECKS_BEFORE_RECOVERY),
    )


def sustained_failures(state, now):
    if state.get("streaks_at") != now:
        return []
    return [
        path for path, streak in state["failure_streaks"].items()
        if streak["checks"] >= FAILURES_BEFORE_ALERT and now - streak["since"] >= ALERT_AFTER_SECONDS
    ]


def run_check(redis, notify, chat_ids, get_samples=check_targets):
    with redis.lock(LOCK_KEY, timeout=90, blocking=False):
        state = json.loads(redis.get(STATE_KEY) or "{}")
        now = int(time.time())
        if now - state.get("checked_at", 0) < MIN_CHECK_INTERVAL:
            return {"status": "recently_checked"}

        samples = get_samples()
        errors = {path: sample["error"] for path, sample in samples.items() if sample["error"]}
        failures = min(state.get("failures", 0) + 1, FAILURES_BEFORE_ALERT) if errors else 0
        previously_alerted = state.get("alerted_chats", chat_ids[:1] if state.get("alerted") else ())
        alerted = set(previously_alerted).intersection(chat_ids)

        update_alert_streaks(state, now, errors)
        sustained = sustained_failures(state, now)
        if alerted and "alert_started_at" not in state:
            # Preserve the recovery owed to recipients notified before this deployment.
            history = state.get("incidents", [])
            state["alert_started_at"] = history[-1]["started_at"] if history else state.get("checked_at", now)
        elif not alerted and sustained:
            state["alert_started_at"] = min(state["failure_streaks"][path]["since"] for path in sustained)
        elif not alerted:
            state.pop("alert_started_at", None)

        record_check(state, now, errors)
        state.update(checked_at=now, failures=failures, errors=errors, samples=samples, samples_at=now)

        def save_state():
            state["alerted_chats"] = sorted(alerted)
            redis.set(STATE_KEY, json.dumps(state))

        def mark_alerted(chat_id):
            alerted.add(chat_id)
            save_state()

        def mark_recovered(chat_id):
            alerted.remove(chat_id)
            if not alerted:
                state.pop("alert_started_at", None)
            save_state()

        save_state()
        status = "degraded" if errors else "healthy"
        LOG.info("Scheduled D-Map check: %s | %s", status, " | ".join(
            f"{path} {measurement_text(sample)}" for path, sample in samples.items()
        ))
        if sustained:
            details = "\n".join(f"• {CHECK_TARGETS[path]} — {measurement_text(samples[path])}" for path in sustained)
            pending = [chat_id for chat_id in chat_ids if chat_id not in alerted]
            send_alert(
                pending, notify, f"🔴 D-Map · сбой длится не менее {ALERT_AFTER_SECONDS // 60} минут\n"
                f"{format_timestamp(now)} · из Render\n{details}\n"
                f"Первая ошибка · {format_timestamp(state['alert_started_at'])}\n"
                f"Успешно в этой проверке · {len(samples) - len(errors)} из {len(samples)}",
                mark_alerted,
            )
        elif state["healthy_checks"] >= HEALTHY_CHECKS_BEFORE_RECOVERY:
            pending = [chat_id for chat_id in chat_ids if chat_id in alerted]
            if pending:
                message = ("🟢 D-Map · все сервисы снова отвечают из Render"
                           f'\nПервая ошибка · {format_timestamp(state["alert_started_at"])}'
                           f"\nВосстановление подтверждено · {format_timestamp(now)}")
                send_alert(pending, notify, message, mark_recovered)

        return {"status": status, "errors": errors}


def render_page(path, content):
    links = []
    for url, label in (("/", "Статус"), ("/report", "Отчёт")):
        current = ' aria-current="page"' if url == path else ""
        links.append(f'<a href="{url}"{current}>{label}</a>')
    return DASHBOARD.substitute(navigation=" ".join(links), content=content, refresh_url=path)


def format_timestamp(timestamp):
    return datetime.fromtimestamp(timestamp, MOSCOW).strftime("%d.%m.%Y, %H:%M МСК")


def format_check_range(first, last):
    if first == last:
        return format_timestamp(first)
    start = datetime.fromtimestamp(first, MOSCOW)
    end = datetime.fromtimestamp(last, MOSCOW)
    if start.date() == end.date():
        return f"{start:%d.%m.%Y, %H:%M}–{end:%H:%M} МСК"
    return f"{format_timestamp(first)} — {format_timestamp(last)}"


def render_dashboard(state):
    errors = state.get("errors")
    checked_at = state.get("checked_at", 0)
    has_result = isinstance(errors, dict) and checked_at > 0
    if not has_result:
        errors = {}
    checked_at_text = format_timestamp(checked_at) if has_result else "ещё не было"
    samples = state.get("samples", {}) if state.get("samples_at") == checked_at else {}
    note = ""
    if not has_result:
        status, summary = "unknown", "Ожидаем результат проверки"
    elif time.time() - checked_at > STALE_AFTER:
        status, summary = "unknown", "Результат проверки устарел"
        note = "Более пяти минут нет новых измерений."
    elif errors:
        if sustained_failures(state, checked_at):
            status, summary = "degraded", "Длительный сбой"
        else:
            status = "warning"
            summary = "Одна проверка со сбоем" if state.get("failures", 1) == 1 else "Есть ошибки при проверке"
        if samples:
            note = f"Успешно в последнем опросе · {len(samples) - len(errors)} из {len(samples)}"
    elif state.get("alerted_chats") and state.get("healthy_checks") == 1:
        status, summary = "warning", "Проверяем восстановление"
        note = "Все адреса ответили. Ждём следующую проверку для подтверждения."
    else:
        status, summary = "healthy", "Проверка прошла"

    targets = []
    for path, name in CHECK_TARGETS.items():
        sample = samples.get(path)
        detail = measurement_text(sample) if sample is not None else errors.get(path, "")
        if status == "unknown" or (sample is None and path not in LEGACY_TARGETS and path not in errors):
            target_status, label = "unknown", "Нет свежих данных"
        elif path in errors:
            target_status, label = "degraded", "Сбой"
        else:
            target_status, label = "healthy", "В норме"
        if status == "unknown" and detail:
            detail = "Последний результат · " + detail
        targets.append(f"""
        <li class="target">
          <div><strong>{name}</strong><code>{path}</code></div>
          <span class="badge" data-state="{target_status}">{label}</span>
          <p class="measurement">{escape(detail)}</p>
        </li>""")

    return render_page("/", f"""
    <p id="refresh-error" role="status" hidden>Не удалось обновить страницу. Ниже — последнее измерение.</p>
    <div id="status-result" data-interval="{SCHEDULE_INTERVAL * 1000}">
    <section class="panel summary" data-state="{status}" aria-labelledby="summary">
      <h2 id="summary">{summary}</h2>
      <p class="muted">Последняя проверка · {checked_at_text}</p>
      {f'<p class="summary-note">{note}</p>' if note else ''}
    </section>
    <ul class="panel" aria-label="Сервисы D-Map">{''.join(targets)}</ul>
    <p class="scope muted">Проверяем страницы входа и ответ API. Тайм-аут сети · {PROBE_TIMEOUT} с.
      Бот уведомляет, когда сбой одного адреса длится минимум {ALERT_AFTER_SECONDS // 60} минут подряд.</p>
    </div>
    """)


def render_incident(incident, last_check):
    start = incident["started_at"]
    recovered = incident["recovered_at"]
    affected = set(incident["targets"]) | set(incident.get("extra_targets", ()))
    names = ", ".join(name for path, name in CHECK_TARGETS.items() if path in affected)
    if recovered is not None:
        status, label = "healthy", "Восстановлено"
        end = f'<p class="muted">Восстановлено · {format_timestamp(recovered)}</p>'
    elif time.time() - last_check > STALE_AFTER:
        status, label, end = "unknown", "Нет свежих данных", ""
    else:
        status, label, end = "degraded", "Продолжается", ""
    minutes = (max(start, recovered if recovered is not None else last_check) - start) // 60
    span = f'<p class="muted">Интервал по наблюдениям · {minutes} мин</p>' if minutes else ""

    changes = incident.get("changes", [])
    entries = []
    for index, change in enumerate(changes):
        if index == 1 and incident.get("omitted_changes"):
            entries.append(f'<li class="muted">Пропущено промежуточных изменений · {incident["omitted_changes"]}</li>')
        details = [f'{CHECK_TARGETS[path]} — {escape(reason)}' for path, reason in change["errors"].items()
                   if path in CHECK_TARGETS]
        when = format_check_range(change["at"], change["last_at"])
        entries.append(f'<li><time>{when}</time><p>{"<br>".join(details)}</p>'
                       f'<small class="muted">Проверок · {change["checks"]}</small></li>')
    if entries:
        partial = '<p class="muted">Подробности первых проверок этого сбоя не сохранились.</p>' if changes[0]["at"] > start else ""
        timeline = (f'<details><summary>Ход сбоя</summary>{partial}'
                    f'<ol class="timeline">{"".join(entries)}</ol></details>')
    else:
        timeline = '<p class="legacy-note muted">Для этой записи сохранены только страницы и время сбоя.</p>'
    return f"""
    <li class="incident">
      <div class="incident-heading"><strong>{names}</strong><span class="badge" data-state="{status}">{label}</span></div>
      <p class="muted">Обнаружено · {format_timestamp(start)}</p>{end}{span}{timeline}
    </li>"""


def render_report(state):
    days, incidents = report_data(state, time.time())
    total = sum(counts["total"] for counts in days.values())
    failed = sum(counts["failed"] for counts in days.values())
    success_rate = f"{100 * (total - failed) / total:.1f}%".replace(".", ",") if total else "—"
    daily_rows = []
    for day, counts in sorted(days.items(), reverse=True):
        label = date.fromisoformat(day).strftime("%d.%m")
        daily_rows.append(f'<tr><th scope="row">{label}</th><td>{counts["total"]}</td><td>{counts["failed"]}</td></tr>')
    daily_table = (
        '<table><thead><tr><th scope="col">Дата</th><th scope="col">Проверок</th><th scope="col">Со сбоями</th>'
        '</tr></thead><tbody>' + "".join(daily_rows) + "</tbody></table>"
        if daily_rows else '<p class="muted report-empty">История пока пуста.</p>'
    )

    incident_rows = [render_incident(incident, state.get("checked_at", 0)) for incident in reversed(incidents)]
    incident_list = (
        '<ul aria-label="История сбоев">' + "".join(incident_rows) + "</ul>"
        if incident_rows else '<p class="muted report-empty">За период сбои не зафиксированы.</p>'
    )

    return render_page("/report", f"""
    <section class="panel report-summary" aria-labelledby="report-summary">
      <h2 id="report-summary">Сводка за {REPORT_DAYS} дней</h2>
      <dl class="metrics">
        <div><dt>Проверок</dt><dd>{total}</dd></div>
        <div><dt>Со сбоями</dt><dd>{failed}</dd></div>
        <div><dt>Успешных</dt><dd>{success_rate}</dd></div>
      </dl>
    </section>
    <section class="panel report-section" aria-labelledby="incidents">
      <h2 id="incidents">Сбои</h2>
      <p class="muted section-note">Запись объединяет проверки со сбоем до первого полностью успешного опроса.</p>
      {incident_list}
    </section>
    <section class="panel report-section" aria-labelledby="daily">
      <h2 id="daily">По дням</h2>
      {daily_table}
    </section>
    """)


def run_schedule(check):
    while True:
        started_at = time.monotonic()
        try:
            result = check()
            if result["status"] == "recently_checked":
                LOG.info("Scheduled D-Map check: recently_checked")
        except TelegramError as error:
            LOG.warning("Scheduled D-Map check could not deliver a Telegram alert: %s", error)
        except Exception as error:
            if isinstance(error, LockError) and not isinstance(error, LockNotOwnedError):
                LOG.info("Scheduled D-Map check skipped because a check is already running")
            else:
                LOG.error("Scheduled D-Map check failed (%s)", type(error).__name__)
        time.sleep(max(0, SCHEDULE_INTERVAL - (time.monotonic() - started_at)))


def create_app(*, schedule=False):
    check_token = os.environ["CHECK_TOKEN"]
    bot_token = os.environ["TELEGRAM_BOT_TOKEN"]
    recipients = os.environ.get("TELEGRAM_CHAT_IDS", os.environ.get("TELEGRAM_CHAT_ID", ""))
    chat_ids = tuple(dict.fromkeys(part.strip() for part in recipients.split(",")))
    if not re.fullmatch(r"[A-Za-z0-9_-]{32,128}", check_token):
        raise ValueError("CHECK_TOKEN must be a random URL-safe secret of 32–128 characters")
    if not re.fullmatch(r"[0-9]+:[A-Za-z0-9_-]+", bot_token):
        raise ValueError("Invalid TELEGRAM_BOT_TOKEN format")
    if len(chat_ids) > 2 or any(not re.fullmatch(r"[1-9][0-9]*", chat_id) for chat_id in chat_ids):
        raise ValueError("TELEGRAM_CHAT_IDS must list one or two private Telegram chat IDs")
    recurring_token = os.environ.get('ROBOKASSA_STATUS_TOKEN', '')
    recurring_owner = os.environ.get('ROBOKASSA_STATUS_OWNER_CHAT_ID', '')
    maintenance = os.environ.get('ROBOKASSA_STATUS_MAINTENANCE_UNTIL', '0')
    if (recurring_token and not re.fullmatch(r'[A-Za-z0-9_-]{43,128}', recurring_token)
            or recurring_owner and (not recurring_token or not re.fullmatch(r'[1-9][0-9]{0,15}', recurring_owner))
            or not re.fullmatch(r'[0-9]{1,10}', maintenance)):
        raise ValueError('Invalid Robokassa status configuration')

    redis = Redis.from_url(
        os.environ["REDIS_URL"], socket_timeout=2, socket_connect_timeout=2,
        retry=Retry(NoBackoff(), 0),
    )

    def notify(chat_id, message):
        telegram(bot_token, "sendMessage", {"chat_id": int(chat_id), "text": message})

    def notify_recurring_owner(message):
        try:
            notify(recurring_owner, message)
        except TelegramRateLimited as error:
            LOG.warning('Robokassa cycle alert rate limited by Telegram')
            return int(time.time()) + error.retry_after + 1
        except TelegramError:
            LOG.warning('Robokassa cycle alert delivery could not be confirmed')
            return False
        return True

    def check_recurring():
        try:
            result = recurring_check.run_check(redis, lambda: read_recurring_status(recurring_token),
                notify_recurring_owner if recurring_owner else None, now=int(time.time()),
                maintenance_until=int(maintenance), timezone=MOSCOW)
        except (RedisError, ValueError) as error:
            LOG.warning('Robokassa cycle check unavailable (%s)', type(error).__name__)
            return {'status': 'no_data', 'label': 'Нет данных'}
        LOG.info('Robokassa cycle check: %s, latest duration_ms=%s', result['status'], result.get('duration_ms'))
        return result

    def check():
        try:
            result = run_check(redis, notify, chat_ids)
        finally:
            if recurring_token:
                recurring = check_recurring()
        if recurring_token:
            result['robokassa_cycle'] = recurring
        return result

    def app(environ, start_response):
        def respond(status, payload, content_type="application/json"):
            if content_type == "application/json":
                payload = json.dumps(payload, ensure_ascii=False)
            body = payload.encode("utf-8")
            start_response(status, [
                ("Content-Type", f"{content_type}; charset=utf-8"),
                ("Cache-Control", "no-store"),
                ("Content-Length", str(len(body))),
            ])
            return [body]

        path = environ["PATH_INFO"]
        method = environ["REQUEST_METHOD"]
        if path in ("/", "/report") and method == "GET":
            render = render_report if path == "/report" else render_dashboard
            try:
                state = json.loads(redis.get(STATE_KEY) or "{}")
                if not isinstance(state, dict):
                    raise ValueError("Invalid monitor state")
            except (RedisError, ValueError):
                content = ('<section class="panel summary" data-state="unknown">'
                           '<h2>Результаты временно недоступны</h2>'
                           '<p>Монитор не смог прочитать сохранённые проверки. Попробуйте обновить страницу.</p></section>')
                return respond("503 Service Unavailable", render_page(path, content), "text/html")
            return respond("200 OK", render(state), "text/html")
        if path == "/healthz" and method == "GET":
            return respond("200 OK", {"ok": True})
        if path not in ("/check", "/test-alert") or method != "POST":
            return respond("404 Not Found", {"ok": False})
        auth = environ.get("HTTP_AUTHORIZATION", "").encode("latin-1")
        if not compare_digest(auth, f"Bearer {check_token}".encode("ascii")):
            return respond("401 Unauthorized", {"ok": False})

        try:
            if path == "/test-alert":
                send_alert(chat_ids, notify, "✅ D-Map · тестовое уведомление из Render")
                return respond("200 OK", {"status": "test_sent"})
            return respond("200 OK", check())
        except TelegramError as error:
            LOG.warning("%s", error)
            return respond("503 Service Unavailable", {"status": "telegram_unavailable"})
        except RedisError as error:
            if isinstance(error, LockError) and not isinstance(error, LockNotOwnedError):
                return respond("202 Accepted", {"status": "check_in_progress"})
            LOG.warning("Monitor state unavailable (%s)", type(error).__name__)
            return respond("503 Service Unavailable", {"status": "state_unavailable"})

    if schedule:
        Thread(target=run_schedule, args=(check,), name="dmap-scheduler", daemon=True).start()

    return app
