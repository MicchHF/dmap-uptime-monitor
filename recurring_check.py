"""Independent liveness check of complete Robokassa worker cycles."""

import json
from datetime import datetime


STATE_KEY = 'dmap:robokassa-cycle:v1:state'
LOCK_KEY = 'dmap:robokassa-cycle:v1:lock'
STALE_AFTER = 20 * 60
MIN_CHECK_INTERVAL = 60
CONFIRM_AFTER = 120
MAX_CONFIRMATION_GAP = CONFIRM_AFTER + MIN_CHECK_INTERVAL


def parse_status(payload, now):
    if not isinstance(payload, dict) or type(payload.get('version')) is not int or payload['version'] != 1:
        return None
    keys = ('enabled', 'last_completed_at', 'previous_completed_at', 'duration_ms')
    if not all(key in payload for key in keys) or type(payload['enabled']) is not bool:
        return None
    last, previous, duration = (payload[key] for key in keys[1:])
    if last is None:
        if previous is not None or duration is not None:
            return None
    elif (type(last) is not int or not 0 < last <= now + 30
          or type(duration) is not int or duration < 0
          or (previous is not None and (type(previous) is not int or not 0 < previous < last))):
        return None
    return payload['enabled'], last, previous, duration


def assess(state, observation, now, maintenance_until):
    state.setdefault('started_at', now)
    if maintenance_until > now:
        state['resume_at'] = maintenance_until
        state.pop('late_since', None)
        return 'maintenance'
    started = max(state['started_at'], state.get('resume_at', 0))
    if now < started:
        return 'maintenance'
    if observation is None:
        state.pop('late_since', None)
        return 'no_data'

    enabled, last, previous, _ = observation
    age = now - max(started, last or 0)
    opened_at = state.get('opened_at')
    if age < STALE_AFTER:
        state.pop('late_since', None)
        if opened_at is not None:
            if enabled and previous is not None and previous > opened_at:
                return 'recovered'
            return 'recovering'
        return 'healthy' if enabled and last is not None and now - last < STALE_AFTER else 'starting'

    if opened_at is not None:
        return 'stalled'
    if now - state.setdefault('late_since', now) >= CONFIRM_AFTER:
        state['opened_at'] = now
        return 'stalled'
    return 'late'


def run_check(redis, read_status, notify_owner, *, now, maintenance_until, timezone):
    with redis.lock(LOCK_KEY, timeout=30, blocking=False):
        state = json.loads(redis.get(STATE_KEY) or '{}')
        if not isinstance(state, dict):
            raise ValueError('Invalid recurring monitor state')
        gap = now - state.get('checked_at', 0)
        if 'checked_at' in state and gap < MIN_CHECK_INTERVAL:
            return result(state['status'], state.get('duration_ms'))
        if gap > MAX_CONFIRMATION_GAP:
            state.pop('late_since', None)
        paused = now < max(maintenance_until, state.get('resume_at', 0))
        observation = None if paused else parse_status(read_status(), now)
        status = assess(state, observation, now, maintenance_until)

        def save():
            redis.set(STATE_KEY, json.dumps(state))

        duration = observation[3] if observation is not None else None
        state.update(status=status, checked_at=now, duration_ms=duration)
        if status == 'stalled' and notify_owner is not None and not state.get('alert_attempted'):
            _, last, _, _ = observation
            if last is None:
                message = '🔴 Рублёвые автоплатежи. Обработчик ещё не завершал проверку с момента включения наблюдения.'
            else:
                timestamp = datetime.fromtimestamp(last, timezone).strftime('%d.%m в %H:%M')
                minutes = (now - last) // 60
                message = (f'🔴 Рублёвые автоплатежи. Обработчик {minutes} мин. не завершал проверку. '
                           f'Последнее завершение {timestamp} МСК.')
            state['alert_attempted'] = True
            state['delivery'] = {'kind': 'alert', 'text': message, 'retry_at': None}
        elif status == 'recovered':
            state.pop('delivery', None)
            if state.pop('alert_delivered', False) and notify_owner is not None:
                message = '🟢 Рублёвые автоплатежи. Обработчик снова работает: завершились два полных прохода.'
                state['delivery'] = {'kind': 'recovery', 'text': message, 'retry_at': None}
            for key in ('opened_at', 'late_since', 'alert_attempted'):
                state.pop(key, None)

        delivery = state.get('delivery')
        allowed_kind = {'stalled': 'alert', 'recovered': 'recovery', 'healthy': 'recovery'}.get(status)
        if (notify_owner is None or delivery is None or delivery['kind'] != allowed_kind
                or (delivery['retry_at'] or 0) > now):
            save()
            return result(status, duration)

        # Persist the attempt before sending. Only an explicit rate limit permits one retry.
        del state['delivery']
        save()
        outcome = notify_owner(delivery['text'])
        if type(outcome) is int and delivery['retry_at'] is None:
            state['delivery'] = {**delivery, 'retry_at': outcome}
            save()
        elif outcome is True and delivery['kind'] == 'alert':
            state['alert_delivered'] = True
            save()
        return result(status, duration)


def result(status, duration):
    if status == 'no_data':
        return {'status': status, 'label': 'Нет данных'}
    if duration is not None:
        return {'status': status, 'duration_ms': duration}
    return {'status': status}
