"""Offline checks for quick start decisions and Airflow API handling."""

import unittest
from datetime import date
from unittest.mock import Mock, patch

from weather_etl import quickstart as qs

DAY = date(2026, 12, 13)
FULL = {"Manila": 1, "Cebu": 1, "Davao": 1}


def response(status=200, **body):
    result = Mock(status_code=status)
    result.json.return_value = body
    return result


@patch.object(qs, "collect")
@patch.object(qs, "coverage")
class CoverageTests(unittest.TestCase):
    def test_first_collection_and_restart(self, coverage, collect):
        coverage.side_effect = [{}, FULL, FULL]
        qs.verify_or_collect(None, DAY, False)
        qs.verify_or_collect(None, DAY, False)
        collect.assert_called_once_with(None, DAY, False)

    def test_partial_recovery_requires_all_configured_cities(self, coverage, collect):
        coverage.side_effect = [{"Manila": 1}, {"Cebu": 1, "Manila": 1, "Other": 1}]
        with self.assertRaisesRegex(RuntimeError, "Davao"):
            qs.verify_or_collect(None, DAY, False)

    def test_refresh_requires_newer_data(self, coverage, collect):
        coverage.side_effect = [FULL, FULL, FULL, dict.fromkeys(FULL, 2)]
        with self.assertRaisesRegex(RuntimeError, "No newer"):
            qs.verify_or_collect(None, DAY, True)
        qs.verify_or_collect(None, DAY, True)
        self.assertEqual(collect.call_count, 2)

    def test_failed_run_cannot_be_hidden_by_existing_data(self, coverage, collect):
        coverage.return_value = FULL
        collect.side_effect = RuntimeError("failed")
        with self.assertRaisesRegex(RuntimeError, "failed"):
            qs.verify_or_collect(None, DAY, True)


class AirflowTests(unittest.TestCase):
    @patch.object(qs.time, "sleep")
    def test_wait_for_registration(self, sleep):
        session = Mock()
        session.get.side_effect = [response(404), response(is_paused=False)]
        qs.wait_for_dag(session)
        sleep.assert_called_once()

    def test_preserve_paused_dag(self):
        session = Mock()
        session.get.return_value = response(is_paused=True)
        with self.assertRaisesRegex(RuntimeError, "Unpause"):
            qs.wait_for_dag(session)
        session.post.assert_not_called()

    @patch.object(qs.time, "sleep")
    @patch.object(qs, "coverage", return_value={})
    def test_monitor_specific_run(self, coverage, sleep):
        session = Mock()
        session.get.side_effect = [
            response(dag_runs=[]), response(state="running"), response(state="success")
        ]
        qs.collect(session, DAY)
        payload = session.post.call_args.kwargs["json"]
        self.assertEqual(payload["conf"], {"weather_date": str(DAY)})
        self.assertEqual(session.get.call_args.args[0], f"{qs.RUNS}/{payload['dag_run_id']}")

    def test_follow_scheduled_run_for_manila_day(self):
        session = Mock()
        run = dict(run_type="scheduled", state="running", dag_run_id="scheduled__today",
                   logical_date="2026-12-12T22:00:00Z")
        yesterday = dict(run, dag_run_id="scheduled__old", logical_date="2026-12-11T22:00:00Z")
        session.get.side_effect = [response(dag_runs=[yesterday, run]), response(state="success")]
        qs.collect(session, DAY)
        session.post.assert_not_called()
        self.assertEqual(session.get.call_args.args[0], f"{qs.RUNS}/scheduled__today")

    @patch.object(qs, "coverage", return_value=FULL)
    def test_finished_during_lookup(self, coverage):
        session = Mock()
        session.get.return_value = response(dag_runs=[])
        qs.collect(session, DAY)
        session.post.assert_not_called()

    def test_resume_failed_run(self):
        session = Mock()
        run = {"dag_run_id": f"manual__quickstart_{DAY}_abc", "state": "running"}
        session.get.side_effect = [response(dag_runs=[run]), response(state="failed")]
        with self.assertRaisesRegex(RuntimeError, "abc failed"):
            qs.collect(session, DAY)
        session.post.assert_not_called()

    @patch.object(qs.time, "monotonic", side_effect=[0, 1201])
    def test_timeout(self, clock):
        session = Mock()
        session.get.return_value = response(dag_runs=[])
        with self.assertRaises(TimeoutError):
            qs.collect(session, DAY, refresh=True)
