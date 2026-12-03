import json
import unittest
from contextlib import nullcontext
from email.message import Message
from io import BytesIO
from unittest.mock import Mock, patch
from urllib.error import HTTPError, URLError
from wsgiref.util import setup_testing_defaults

import monitor
from redis.exceptions import LockError


class MonitorTests(unittest.TestCase):
    def setUp(self):
        self.data = {}
        self.redis = Mock()
        self.redis.lock.return_value = nullcontext()
        self.redis.get.side_effect = self.data.get
        self.redis.set.side_effect = self.data.__setitem__
        self.notify = Mock()
        self.chat_ids = ('123', '456')
        self.errors = Mock(return_value={"/map/": "тайм-аут"})

    def check_at(self, when):
        def measurements():
            errors = self.errors()
            return {
                path: {"http_status": None if path in errors else 200, "elapsed_ms": 125,
                       "error": errors.get(path)}
                for path in monitor.CHECK_TARGETS
            }

        with patch.object(monitor.time, "time", return_value=when):
            return monitor.run_check(self.redis, self.notify, self.chat_ids, measurements)

    def test_one_alert_per_incident_and_one_recovery(self):
        for when in (120, 240, 360, 480, 600):
            self.check_at(when)
        self.notify.assert_not_called()
        self.check_at(720)
        self.assertIn("Карта — тайм-аут · 125 мс", self.notify.call_args.args[1])
        self.assertIn("3 из 4", self.notify.call_args.args[1])
        self.check_at(840)
        self.assertEqual(self.notify.call_count, 2)
        self.errors.return_value = {}
        self.check_at(960)
        self.assertEqual(self.notify.call_count, 2)
        self.check_at(1080)
        self.assertIn("снова отвечают", self.notify.call_args.args[1])
        self.assertIn("Первая ошибка", self.notify.call_args.args[1])
        self.check_at(1200)
        self.assertEqual(self.notify.call_count, 4)

    def test_retry_does_not_count_as_second_failed_check(self):
        self.check_at(120)
        self.assertEqual(self.check_at(125)["status"], "recently_checked")
        self.errors.assert_called_once()
        self.notify.assert_not_called()

    def test_partial_delivery_retries_only_the_missing_chat(self):
        def reject_first_chat(chat_id, _message):
            if chat_id == "123":
                raise monitor.TelegramError("test")

        for when in (120, 240, 360, 480, 600):
            self.check_at(when)
        self.notify.side_effect = reject_first_chat
        with self.assertRaises(monitor.TelegramError):
            self.check_at(720)
        self.assertEqual(json.loads(self.data[monitor.STATE_KEY])["alerted_chats"], ["456"])
        self.assertEqual([call.args[0] for call in self.notify.call_args_list], ["123", "456"])
        self.notify.reset_mock(side_effect=True)
        self.check_at(840)
        self.assertEqual(self.notify.call_args.args[0], "123")
        self.notify.assert_called_once()

        self.errors.return_value = {}
        self.check_at(960)
        self.notify.side_effect = reject_first_chat
        with self.assertRaises(monitor.TelegramError):
            self.check_at(1080)
        self.assertEqual(json.loads(self.data[monitor.STATE_KEY])["alerted_chats"], ["123"])
        self.notify.reset_mock(side_effect=True)
        self.check_at(1200)
        self.assertEqual(self.notify.call_args.args[0], "123")
        self.notify.assert_called_once()
        self.assertEqual(json.loads(self.data[monitor.STATE_KEY])["alerted_chats"], [])

    def test_report_records_short_and_continuing_incidents(self):
        self.check_at(120)
        self.assertEqual(self.check_at(125)["status"], "recently_checked")
        self.errors.return_value = {}
        self.check_at(240)
        self.notify.assert_not_called()
        self.errors.return_value = {"/map/": "тайм-аут"}
        self.check_at(360)
        self.errors.return_value = {"/map/cabinet/": "HTTP 503"}
        self.check_at(480)

        state = json.loads(self.data[monitor.STATE_KEY])
        self.assertEqual(state["report_days"]["1970-01-01"], {"total": 4, "failed": 3})
        self.assertEqual([(i["started_at"], i["recovered_at"], i["targets"]) for i in state["incidents"]], [
            (120, 240, ["/map/"]),
            (360, None, ["/map/", "/map/cabinet/"]),
        ])
        self.assertEqual([e["errors"] for e in state["incidents"][-1]["changes"]],
                         [{"/map/": "тайм-аут"}, {"/map/cabinet/": "HTTP 503"}])
        with patch.object(monitor.time, "time", return_value=480):
            page = monitor.render_report(state)
        self.assertIn('href="/report" aria-current="page"', page)
        self.assertIn("25,0%", page)
        self.assertIn("Восстановлено", page)
        self.assertIn("Продолжается", page)
        self.assertIn("Админка — HTTP 503", page)
        self.assertIn("Ход сбоя", page)

    def test_report_expires_completed_incidents_but_keeps_an_ongoing_one(self):
        self.check_at(120)
        self.errors.return_value = {}
        self.check_at(240)
        self.errors.return_value = {"/map/": "тайм-аут"}
        self.check_at(360)

        now = 31 * 24 * 60 * 60
        self.check_at(now)
        state = json.loads(self.data[monitor.STATE_KEY])
        self.assertEqual(len(state["report_days"]), 1)
        self.assertEqual(len(state["incidents"]), 1)
        active = state["incidents"][0]
        self.assertEqual((active["started_at"], active["recovered_at"], active["targets"]), (360, None, ["/map/"]))
        self.assertEqual(active["changes"], [{"at": 360, "last_at": now, "checks": 2, "errors": {"/map/": "тайм-аут"}}])

    def test_latest_results_change_from_single_failure_to_confirmed_then_stale(self):
        self.errors.return_value = {"/map/account/": "тайм-аут"}
        self.check_at(120)
        with patch.object(monitor.time, "time", return_value=120):
            page = monitor.render_dashboard(json.loads(self.data[monitor.STATE_KEY]))
        self.assertIn("Одна проверка со сбоем", page)
        self.assertIn("HTTP 200 · 125 мс", page)
        self.assertIn("тайм-аут · 125 мс", page)
        self.check_at(240)
        with patch.object(monitor.time, "time", return_value=240):
            self.assertIn("Есть ошибки при проверке", monitor.render_dashboard(json.loads(self.data[monitor.STATE_KEY])))
        for when in (360, 480, 600, 720):
            self.check_at(when)
        state = json.loads(self.data[monitor.STATE_KEY])
        self.assertEqual(state["incidents"][0]["targets"], [])
        self.assertEqual(state["incidents"][0]["extra_targets"], ["/map/account/"])
        with patch.object(monitor.time, "time", return_value=721):
            self.assertIn("Длительный сбой", monitor.render_dashboard(state))
            self.assertIn("Личный кабинет", monitor.render_report(state))
        with patch.object(monitor.time, "time", return_value=1080):
            self.assertIn("Результат проверки устарел", monitor.render_dashboard(state))
            self.assertNotIn(">В норме<", monitor.render_dashboard(state))
            self.assertNotIn(">Продолжается<", monitor.render_report(state))

    def test_upgrade_preserves_legacy_history_and_only_shows_measured_pages(self):
        legacy = {"checked_at": 120, "errors": {"/map/cabinet/": "ошибка TLS"}, "failures": 2,
                  "alerted_chats": list(self.chat_ids),
                  "incidents": [{"started_at": 100, "recovered_at": None, "targets": ["/map/cabinet/"]}],
                  "report_days": {"1970-01-01": {"total": 12, "failed": 2}}}
        self.data[monitor.STATE_KEY] = json.dumps(legacy)
        with patch.object(monitor.time, "time", return_value=120):
            page = monitor.render_dashboard(legacy)
            self.assertIn("Нет свежих данных", page.split("<strong>Личный кабинет</strong>")[1].split("</li>")[0])
            self.assertIn("ошибка TLS", page)
            self.assertIn("Для этой записи сохранены только", monitor.render_report(legacy))
        self.errors.return_value = {"/map/account/": "тайм-аут"}
        self.check_at(240)
        self.notify.assert_not_called()
        state = json.loads(self.data[monitor.STATE_KEY])
        self.assertEqual(state["report_days"]["1970-01-01"], {"total": 13, "failed": 3})
        with patch.object(monitor.time, "time", return_value=241):
            report = monitor.render_report(state)
            self.assertIn("Подробности первых проверок", report)
            self.assertIn("Админка — ошибка TLS", report)
            self.assertIn("Личный кабинет — тайм-аут", report)
        self.errors.return_value = {}
        self.check_at(360)
        self.notify.assert_not_called()
        self.check_at(480)
        self.assertEqual(self.notify.call_count, 2)
        self.assertIn(monitor.format_timestamp(100), self.notify.call_args.args[1])

    def test_alternating_failures_bound_history_and_keep_first_and_last(self):
        count = monitor.MAX_CHANGES_PER_INCIDENT + 4
        for index in range(count):
            path = "/map/account/" if index % 2 else "/map/health"
            self.errors.return_value = {path: "тайм-аут"}
            self.check_at((index + 1) * 120)
        incident = json.loads(self.data[monitor.STATE_KEY])["incidents"][0]
        self.assertEqual(len(incident["changes"]), monitor.MAX_CHANGES_PER_INCIDENT)
        self.assertEqual((incident["changes"][0]["at"], incident["changes"][-1]["at"]), (120, count * 120))
        self.assertEqual(incident["omitted_changes"], 4)
        self.notify.assert_not_called()

    def test_only_the_sustained_address_is_named_even_if_the_error_changes(self):
        for when in (120, 240, 360, 480, 600):
            self.check_at(when)
        self.errors.return_value = {"/map/": "HTTP 503", "/map/health": "тайм-аут"}
        self.check_at(720)
        self.assertEqual(self.notify.call_count, 2)
        message = self.notify.call_args.args[1]
        self.assertIn("Карта — HTTP 503", message)
        self.assertNotIn("API —", message)
        self.assertIn("2 из 4", message)

    def test_extra_polls_cannot_shorten_the_ten_minute_window(self):
        for when in range(120, 720, 60):
            self.check_at(when)
        self.notify.assert_not_called()
        self.check_at(720)
        self.assertEqual(self.notify.call_count, 2)

    def test_missing_polls_and_old_five_second_timeouts_cannot_confirm_an_alert(self):
        self.data[monitor.STATE_KEY] = json.dumps({"checked_at": 120, "failures": 2, "errors": self.errors()})
        for when in (240, 360, 480, 600, 720):
            self.check_at(when)
        self.check_at(1200)  # No observations during an eight-minute gap.
        for when in (1320, 1440, 1560, 1680):
            self.check_at(when)
        self.notify.assert_not_called()
        self.check_at(1800)
        self.assertEqual(self.notify.call_count, 2)
        self.assertIn(monitor.format_timestamp(1200), self.notify.call_args.args[1])

    def test_one_healthy_round_does_not_close_or_reannounce_an_alert(self):
        for when in range(120, 721, 120):
            self.check_at(when)
        self.errors.return_value = {}
        self.check_at(840)
        with patch.object(monitor.time, "time", return_value=840):
            self.assertIn("Проверяем восстановление", monitor.render_dashboard(json.loads(self.data[monitor.STATE_KEY])))
        self.errors.return_value = {"/map/": "тайм-аут"}
        for when in range(960, 1561, 120):
            self.check_at(when)
        self.assertEqual(self.notify.call_count, 2)
        self.errors.return_value = {}
        self.check_at(1680)
        self.check_at(2400)  # A missed interval also interrupts recovery confirmation.
        self.assertEqual(self.notify.call_count, 2)
        self.check_at(2520)
        self.assertEqual(self.notify.call_count, 4)
        self.assertIn(monitor.format_timestamp(120), self.notify.call_args.args[1])
        self.assertNotIn("alert_started_at", json.loads(self.data[monitor.STATE_KEY]))

    def test_only_long_successful_responses_count_as_slow_and_delivery_uses_its_own_timeout(self):
        for seconds, expected in ((5.3, None), (19.9, None), (20.1, "медленный ответ")):
            response = BytesIO(b"<!doctype html>")
            response.status = 200
            response.headers = Message()
            response.headers["Content-Type"] = "text/html"
            with self.subTest(seconds=seconds), patch.object(monitor, "build_opener") as opener, patch.object(
                monitor.time, "monotonic", side_effect=[100, 100 + seconds]
            ):
                opener.return_value.open.return_value = response
                sample = monitor.probe("/map/")
                self.assertEqual((sample["http_status"], sample["error"]), (200, expected))
                self.assertEqual(opener.return_value.open.call_args.kwargs["timeout"], 20)
        with patch.object(monitor, "build_opener") as opener:
            opener.return_value.open.return_value = BytesIO(b'{"ok":true,"result":{}}')
            monitor.telegram("1:dummy", "sendMessage", {})
            self.assertEqual(opener.return_value.open.call_args.kwargs["timeout"], 5)

    def test_probe_reports_status_elapsed_and_validated_content(self):
        def read_probe(path, content_type, body):
            response = BytesIO(body)
            response.status = 200
            response.headers = Message()
            response.headers["Content-Type"] = content_type
            with patch.object(monitor, "build_opener") as opener, patch.object(
                monitor.time, "monotonic", side_effect=[2.0, 2.125]
            ):
                opener.return_value.open.return_value = response
                return monitor.probe(path)

        valid = read_probe("/map/account/", "text/html", b"<!doctype html><title>Account</title>")
        self.assertEqual(valid, {"http_status": 200, "error": None, "elapsed_ms": 125})
        self.assertTrue(read_probe("/map/account/", "text/plain", b"OK")["error"])
        self.assertTrue(read_probe("/map/health", "application/json", b"{}")["error"])
        self.assertTrue(read_probe("/map/health", "application/json", b"invalid")["error"])
        self.assertIsNone(read_probe("/map/health", "application/json",
                                     json.dumps({"ok": True, "release": "b" * 40}).encode())["error"])

    def test_probe_reports_network_errors_without_inventing_an_http_code(self):
        cases = [
            (URLError(TimeoutError()), None, "тайм-аут"),
            (URLError(monitor.socket.gaierror()), None, "ошибка DNS"),
            (URLError(monitor.ssl.SSLError()), None, "ошибка TLS"),
            (HTTPError(monitor.ORIGIN, 503, "", {}, BytesIO()), 503, "HTTP 503"),
        ]
        for error, status, expected in cases:
            with self.subTest(error=expected), patch.object(monitor, "build_opener") as opener:
                opener.return_value.open.side_effect = error
                sample = monitor.probe("/map/")
                self.assertEqual((sample["http_status"], sample["error"]), (status, expected))
        self.assertEqual(monitor.measurement_text({"http_status": 503, "error": "HTTP 503", "elapsed_ms": 5020}),
                         "HTTP 503 · 5,0 с")

    def test_timeout_after_headers_retains_the_received_http_status(self):
        response = Mock(status=200)
        response.headers.get_content_type.return_value = "text/html"
        response.read.side_effect = TimeoutError()
        with patch.object(monitor, "build_opener") as opener:
            opener.return_value.open.return_value = nullcontext(response)
            sample = monitor.probe("/map/")
        self.assertEqual((sample["http_status"], sample["error"]), (200, "тайм-аут"))
        self.assertIn("HTTP 200 · тайм-аут", monitor.measurement_text(sample))

    def test_public_views_distinguish_unreadable_state_from_an_empty_history(self):
        config = {"CHECK_TOKEN": "x" * 32, "TELEGRAM_BOT_TOKEN": "1:dummy",
                  "TELEGRAM_CHAT_IDS": "123", "REDIS_URL": "redis://localhost:6379"}
        self.redis.get.side_effect = monitor.RedisError("internal detail")
        with patch.dict(monitor.os.environ, config), patch.object(monitor.Redis, "from_url", return_value=self.redis):
            app = monitor.create_app()
        for path in ("/", "/report"):
            start = Mock()
            page = b"".join(app({"PATH_INFO": path, "REQUEST_METHOD": "GET"}, start)).decode()
            self.assertEqual(start.call_args.args[0], "503 Service Unavailable")
            self.assertIn("Результаты временно недоступны", page)
            self.assertNotIn("Последняя проверка", page)
            self.assertNotIn("История пока пуста", page)
            self.assertNotIn("internal detail", page)


    def test_endpoints_require_auth_and_overlapping_check_is_skipped(self):
        config = {
            "CHECK_TOKEN": "x" * 32,
            "TELEGRAM_BOT_TOKEN": "1:dummy",
            "TELEGRAM_CHAT_IDS": "123, 456, 123",
            "REDIS_URL": "redis://localhost:6379",
        }
        with patch.dict(monitor.os.environ, config), patch.object(
            monitor.Redis, "from_url", return_value=self.redis
        ), patch.object(monitor, "telegram") as telegram:
            app = monitor.create_app()

            def request(path, method="POST", authorization=""):
                environ = {}
                setup_testing_defaults(environ)
                environ.update(PATH_INFO=path, REQUEST_METHOD=method, HTTP_AUTHORIZATION=authorization)
                start = Mock()
                response = b"".join(app(environ, start))
                return start.call_args.args[0], json.loads(response)

            self.assertEqual(request("/healthz", "GET"), ("200 OK", {"ok": True}))
            self.assertEqual(request("/check")[0], "401 Unauthorized")
            self.assertEqual(request("/test-alert", authorization="Bearer иной".encode().decode("latin-1"))[0],
                             "401 Unauthorized")
            self.redis.lock.assert_not_called()
            telegram.assert_not_called()
            auth = "Bearer " + config["CHECK_TOKEN"]
            self.redis.lock.side_effect = LockError()
            self.assertEqual(request("/check", authorization=auth),
                             ("202 Accepted", {"status": "check_in_progress"}))
            self.assertEqual(request("/test-alert", authorization=auth),
                             ("200 OK", {"status": "test_sent"}))
            self.assertEqual([call.args[2]["chat_id"] for call in telegram.call_args_list], [123, 456])


if __name__ == "__main__":
    unittest.main()
