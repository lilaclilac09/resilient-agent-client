"""Run from the repo root: python3 -m unittest discover -s scripts."""

import contextlib
import csv
import io
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import repro_24_agents as replay


class ReplayTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.log = Path(tmp.name) / "run.jsonl"
        self.report = Path(tmp.name) / "run.md"
        self.args = ["replay", "--log", str(self.log), "--report", str(self.report)]

    def rows(self):
        with Path(str(self.log) + ".tsv").open() as f:
            return list(csv.DictReader(f, delimiter="\t"))

    def test_cached_runner_does_not_skip_build_or_override_cargo_path(self):
        root = self.log.parent
        stale = root / "target/release/examples/repro_runner"
        stale.parent.mkdir(parents=True)
        stale.touch()
        current = root / "other-target/release/examples/repro_runner"
        artifact = {"target": {"name": "repro_runner"}, "executable": str(current)}
        with patch.object(replay, "REPO_ROOT", root), patch.object(subprocess, "run") as build:
            build.return_value.stdout = json.dumps(artifact)
            self.assertEqual(replay.build_runner(), current)
            self.assertEqual(build.call_args.args[0][:2], ["cargo", "build"])
            build.side_effect = subprocess.CalledProcessError(1, "cargo")
            with self.assertRaises(subprocess.CalledProcessError):
                replay.build_runner()

    def test_report_cannot_overwrite_hard_linked_history(self):
        history = Path(str(self.log) + ".tsv")
        history.write_text("previous run\n")
        os.link(history, self.report)
        with patch.object(sys, "argv", self.args), patch.object(replay, "build_runner") as build, \
                contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as error:
            replay.main()
        self.assertEqual(error.exception.code, 2)
        build.assert_not_called()
        self.assertEqual(history.read_text(), "previous run\n")

    def test_bad_proxy_stops_before_load_and_preserves_history(self):
        self.report.write_text("previous run")
        with socket.socket() as reserved, patch.object(replay, "run_case") as load:
            reserved.bind(("127.0.0.1", 0))  # Bound, not listening.
            for proxy in (f"http://127.0.0.1:{reserved.getsockname()[1]}",
                          "http://user:private@localhost:1234", ""):
                err = io.StringIO()
                with patch.object(sys, "argv", self.args + ["--vpn-proxy", proxy]), \
                        contextlib.redirect_stderr(err):
                    self.assertEqual(replay.main(), 2)
                self.assertIn("No load started", err.getvalue())
                self.assertNotIn("private", err.getvalue())
            load.assert_not_called()
        self.assertEqual(self.report.read_text(), "previous run")
        self.assertFalse(self.log.exists())
        rows = self.rows()
        self.assertEqual([r["Result"] for r in rows], ["FAIL"] * 3)
        self.assertIn("CONNECT via", rows[0]["Notes"])
        self.assertNotIn("private", str(rows))

    def test_proxy_check_allows_handshake_within_replay_timeout(self):
        proxy = replay.SimulatedVpnProxy(handshake_delay_ms=5300)
        self.addCleanup(proxy.close)
        replay.check_proxy(replay.build_runner(), f"http://127.0.0.1:{proxy.port}")
        self.assertEqual(proxy.tunnels, 1)

    def test_proxy_check_requires_tunnel_and_health_response(self):
        runner = replay.build_runner()
        proxy = replay.SimulatedVpnProxy(handshake_delay_ms=0)
        self.addCleanup(proxy.close)
        replay.check_proxy(runner, f"http://127.0.0.1:{proxy.port}")
        self.assertEqual(proxy.tunnels, 1)
        not_proxy = replay.ResilientHealthServer()
        self.addCleanup(not_proxy.close)
        with self.assertRaisesRegex(ValueError, "CONNECT via"):
            replay.check_proxy(runner, f"http://127.0.0.1:{not_proxy.port}")

    def test_timeout_stops_the_runner_and_records_a_failed_run(self):
        with patch.object(sys, "argv", self.args), patch.object(replay, "build_runner"), \
                patch.object(subprocess, "Popen") as popen, contextlib.redirect_stderr(io.StringIO()):
            proc = popen.return_value
            proc.communicate.side_effect = [subprocess.TimeoutExpired("runner", 120), ("", "")]
            self.assertEqual(replay.main(), 1)
            proc.kill.assert_called_once()
            self.assertEqual(proc.communicate.call_count, 2)
        self.assertEqual([r["Result"] for r in self.rows()], ["FAIL"])

    def test_partial_recovery_fails_even_when_health_and_reuse_pass(self):
        def case(runner, mode, url, health, agents, run_id, *, rounds=1, soak_secs=0, **kwargs):
            total = agents * rounds
            recovery = run_id == "step8-recovery"
            failed = missing if recovery else 0
            events = [dict(type="rsi_event", job_id="job", agent_id="agent", stage="queue_wait",
                           error="circuit open", compensation="requeue", final_outcome=(
                               "failed_retryable" if failed else "succeeded_after_requeue"))] if recovery else []
            return dict(agents=agents, rounds=rounds, soak_secs=soak_secs, total_submitted=total,
                        succeeded=total - failed, failed_retryable=failed, failed_non_retryable=0,
                        handshake_failed=0, timed_out=0, lost_agents=0, failure_stages={},
                        connections_opened=1, connections_reused=total-1, health_ok=1, health_fail=0,
                        fd_start=4, fd_peak=5, fd_end=4, rsi_events=len(events)), events, []

        with patch.object(sys, "argv", self.args), patch.object(replay, "build_runner"), \
                patch.object(replay, "run_case", case), contextlib.redirect_stdout(io.StringIO()), \
                contextlib.redirect_stderr(io.StringIO()):
            for missing, code in [(48, 1), (72, 1), (0, 0)]:
                self.assertEqual(replay.main(), code)
                self.assertIn("Overall: FAIL" if code else "Overall: PASS", self.report.read_text())
        self.assertEqual([r["Result"] for r in self.rows()], ["FAIL", "FAIL", "PASS"])

    def test_missing_job_cannot_be_hidden_by_lowering_submitted(self):
        s = dict(agents=24, rounds=3, soak_secs=0, succeeded=71, total_submitted=71,
                 failed_retryable=0, failed_non_retryable=0, timed_out=0, handshake_failed=0, lost_agents=0)
        self.assertFalse(replay.complete(s))
        self.assertFalse(replay.complete(dict(s, soak_secs=60, succeeded=0, total_submitted=0)))
