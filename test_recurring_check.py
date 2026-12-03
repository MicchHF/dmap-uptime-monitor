import json
import unittest
from contextlib import nullcontext
from io import BytesIO
from unittest.mock import Mock, patch
from urllib.error import HTTPError, URLError
from wsgiref.util import setup_testing_defaults

import monitor
import recurring_check


def snapshot(last=None, previous=None, enabled=True):
    return {'version': 1, 'enabled': enabled, 'last_completed_at': last,
            'previous_completed_at': previous, 'duration_ms': 500 if last else None}


class RecurringCheckTests(unittest.TestCase):
    def setUp(self):
        self.data = {}
        self.redis = Mock()
        self.redis.lock.return_value = nullcontext()
        self.redis.get.side_effect = self.data.get
        self.redis.set.side_effect = self.data.__setitem__
        self.read = Mock(return_value=snapshot())
        self.notify = Mock(return_value=True)

    def check(self, now, maintenance_until=0, notifications=True):
        return recurring_check.run_check(self.redis, self.read, self.notify if notifications else None,
            now=now, maintenance_until=maintenance_until, timezone=monitor.MOSCOW)

    def test_start_if_never_completed_and_wait_for_two_checks(self):
        self.assertEqual(self.check(1000)['status'], 'starting')
        self.assertEqual(self.check(2140)['status'], 'starting')
        self.assertEqual(self.check(2200)['status'], 'late')
        self.assertEqual(self.check(2250)['status'], 'late')
        self.assertEqual(self.check(2319)['status'], 'late')
        self.assertEqual(self.check(2379)['status'], 'stalled')
        self.assertIn('ещё не завершал', self.notify.call_args.args[0])
        self.check(2500)
        self.notify.assert_called_once()

    def test_outage_and_two_distinct_cycles_for_recovery_across_restarts(self):
        self.read.return_value = snapshot(990, 930)
        self.assertEqual(self.check(1000)['status'], 'healthy')
        self.check(2200)
        self.check(2320)
        self.assertIn('МСК', self.notify.call_args.args[0])
        self.read.return_value = None
        self.assertEqual(self.check(2440)['status'], 'no_data')
        self.assertEqual(json.loads(self.data[recurring_check.STATE_KEY])['opened_at'], 2320)
        self.read.return_value = snapshot(2500, 990)
        self.assertEqual(self.check(2560)['status'], 'recovering')
        self.assertEqual(self.check(2680)['status'], 'recovering')
        self.read.return_value = snapshot(2710, 2500)
        self.assertEqual(self.check(2800)['status'], 'recovered')
        self.assertIn('два полных прохода', self.notify.call_args.args[0])
        self.assertEqual(self.check(2920)['status'], 'healthy')
        self.assertEqual(self.notify.call_count, 2)

    def test_no_data_resets_confirmation_sequence(self):
        self.check(1000)
        self.check(2200)
        self.read.return_value = {'version': 1, 'enabled': True}
        self.assertEqual(self.check(2320), {'status': 'no_data', 'label': 'Нет данных'})
        self.read.return_value = snapshot()
        self.assertEqual(self.check(2440)['status'], 'late')
        self.notify.assert_not_called()
        self.assertEqual(self.check(2560)['status'], 'stalled')

    def test_gap_between_polls_requires_two_fresh_confirmations(self):
        self.check(1000)
        self.assertEqual(self.check(2200)['status'], 'late')
        self.assertEqual(self.check(2500)['status'], 'late')
        self.notify.assert_not_called()
        self.assertEqual(self.check(2620)['status'], 'stalled')

    def test_disabled_worker_is_late_only_after_its_latest_completion_is_stale(self):
        self.check(1000)
        self.read.return_value = snapshot(2150, 2090, enabled=False)
        self.assertEqual(self.check(2200)['status'], 'starting')
        self.assertEqual(self.check(2320)['status'], 'starting')
        self.assertEqual(self.check(3360)['status'], 'late')
        self.notify.assert_not_called()
        self.assertEqual(self.check(3480)['status'], 'stalled')
        self.notify.assert_called_once()

    def test_maintenance_pauses_probes_and_end_restarts_grace(self):
        self.check(1000)
        self.read.reset_mock()
        self.assertEqual(self.check(2200, maintenance_until=2500)['status'], 'maintenance')
        self.assertEqual(self.check(2320)['status'], 'maintenance')
        self.read.assert_not_called()
        self.assertEqual(self.check(2500)['status'], 'starting')
        self.assertEqual(self.check(3700)['status'], 'late')
        self.notify.assert_not_called()
        self.assertEqual(self.check(3820)['status'], 'stalled')

    def test_observe_only_can_be_enabled_later_and_uncertain_send_does_not_repeat(self):
        self.read.return_value = snapshot(enabled=False)
        self.check(1000, notifications=False)
        self.check(2200, notifications=False)
        self.check(2320, notifications=False)
        self.notify.assert_not_called()
        self.notify.return_value = False
        self.assertEqual(self.check(2440)['status'], 'stalled')
        self.check(2560)
        self.read.return_value = snapshot(2650, 2590)
        self.assertEqual(self.check(2680)['status'], 'recovered')
        self.notify.assert_called_once()

    def test_explicit_rate_limit_retries_once_per_event_after_deadline(self):
        self.check(1000)
        self.check(2200)
        self.notify.side_effect = [2620, True, 3020, 3600]
        self.check(2320)
        for now in (2440, 2560):
            self.check(now)
        self.notify.assert_called_once()
        self.check(2620)
        self.check(2680)
        self.assertEqual(self.notify.call_count, 2)
        self.read.return_value = snapshot(2700, 2660)
        self.check(2800)
        self.check(2920)
        self.assertEqual(self.notify.call_count, 3)
        self.check(3040)
        self.check(3600)
        self.assertEqual(self.notify.call_count, 4)

    def test_explicit_telegram_429_reports_the_later_retry_deadline_input(self):
        headers = {'Retry-After': '75'}
        body = BytesIO(b'{"ok":false,"parameters":{"retry_after":120}}')
        error = HTTPError('https://example.invalid/', 429, 'rate limit', headers, body)
        with patch.object(monitor, 'build_opener') as opener:
            opener.return_value.open.side_effect = error
            with self.assertRaises(monitor.TelegramRateLimited) as caught:
                monitor.telegram('1:fixture', 'sendMessage', {})
        self.assertEqual(caught.exception.retry_after, 120)
        self.assertTrue(body.closed)
        with patch.object(monitor.time, 'time', return_value=1000):
            self.assertEqual(monitor.rate_limit_delay({}, 'Thu, 01 Jan 1970 00:18:20 GMT'), 100)
    def test_bad_status_schemas_cannot_count_as_observations(self):
        good = snapshot(990, 930)
        self.assertEqual(recurring_check.parse_status(good, 1000), (True, 990, 930, 500))
        for data in ({**good, 'version': True}, {**good, 'last_completed_at': 1040},
                     {**good, 'previous_completed_at': 990}, {**good, 'duration_ms': -1}):
            self.assertIsNone(recurring_check.parse_status(data, 1000))

    def test_network_failure_does_not_escape_probe(self):
        with patch.object(monitor, 'build_opener') as opener:
            opener.return_value.open.side_effect = URLError('fixture')
            self.assertIsNone(monitor.read_recurring_status('x' * 43))
            request = opener.return_value.open.call_args.args[0]
            self.assertEqual(request.full_url, monitor.ORIGIN + monitor.RECURRING_STATUS_PATH)
            self.assertEqual(request.get_header('Authorization'), 'Bearer ' + 'x' * 43)

    def test_existing_monitor_checks_both_surfaces_but_sends_only_one_owner_message(self):
        config = {'CHECK_TOKEN': 'x' * 32, 'TELEGRAM_BOT_TOKEN': '1:fixture', 'REDIS_URL': 'redis://localhost',
            'TELEGRAM_CHAT_IDS': '123,456', 'ROBOKASSA_STATUS_TOKEN': 'y' * 43,
            'ROBOKASSA_STATUS_OWNER_CHAT_ID': '123'}
        healthy = {'error': None, 'http_status': 200, 'elapsed_ms': 10}
        with patch.dict(monitor.os.environ, config, clear=True), patch.object(monitor.Redis, 'from_url',
                return_value=self.redis), patch.object(monitor, 'probe', return_value=healthy), patch.object(
                monitor, 'read_recurring_status', return_value=snapshot()), patch.object(monitor, 'telegram') as telegram:
            app = monitor.create_app()
            for now in (1000, 2200, 2320, 2440):
                environ = {}
                setup_testing_defaults(environ)
                environ.update(PATH_INFO='/check', REQUEST_METHOD='POST', HTTP_AUTHORIZATION='Bearer ' + 'x' * 32)
                with patch.object(monitor.time, 'time', return_value=now):
                    result = json.loads(b''.join(app(environ, Mock())))
                self.assertEqual(result['status'], 'healthy')
            self.assertEqual(result['robokassa_cycle']['status'], 'stalled')
            telegram.assert_called_once()
            self.assertEqual(telegram.call_args.args[2]['chat_id'], 123)
