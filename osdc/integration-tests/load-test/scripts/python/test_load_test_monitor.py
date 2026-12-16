"""Unit tests for load test monitoring and reporting."""

import json
import subprocess
from datetime import UTC, datetime
from unittest.mock import MagicMock, patch

import pytest
import yaml
from distribution import RunnerAllocation
from load_test_monitor import (
    JobResult,
    LoadTestResults,
    _build_label_lookup,
    _collect_job_results,
    _get_filtered_runs,
    _get_progress_jobs,
    _print_progress,
    parse_runner_type,
    print_load_test_report,
    wait_for_load_test,
)
from load_test_run import branch_name
from workflow_generator import generate_workflow

# ── parse_runner_type ────────────────────────────────────────────────────


class TestParseRunnerType:
    def test_simple_label(self):
        assert parse_runner_type("load-l-x86iavx512-8-16 (42)") == "l-x86iavx512-8-16"

    def test_no_matrix_index(self):
        assert parse_runner_type("load-l-x86iavx512-8-16") == "l-x86iavx512-8-16"

    def test_gpu_label(self):
        assert parse_runner_type("load-l-x86iavx512-29-115-t4 (1)") == "l-x86iavx512-29-115-t4"

    def test_gpu_multi(self):
        assert parse_runner_type("load-l-x86iavx512-45-172-t4-4 (3)") == "l-x86iavx512-45-172-t4-4"

    def test_arm64(self):
        assert parse_runner_type("load-l-arm64g3-16-62 (10)") == "l-arm64g3-16-62"

    def test_non_load_test_job(self):
        assert parse_runner_type("build-image") is None

    def test_empty_string(self):
        assert parse_runner_type("") is None

    def test_split_part(self):
        assert parse_runner_type("load-l-x86iavx512-8-16-part0 (1)") == "l-x86iavx512-8-16-part0"


# ── _build_label_lookup ──────────────────────────────────────────────────


class TestBuildLabelLookup:
    def test_osdc_label(self):
        allocs = [
            RunnerAllocation("l-x86iavx512-8-16", 10, 0, 0.5, False, False, 0),
        ]
        lookup = _build_label_lookup(allocs)
        assert lookup["l-x86iavx512-8-16"] == "l-x86iavx512-8-16"

    def test_part_suffixed_lookup(self):
        allocs = [
            RunnerAllocation("l-x86iavx512-8-16", 300, 0, 0.5, False, False, 0),
        ]
        lookup = _build_label_lookup(allocs)
        # Part-suffixed keys should map back to the original label
        assert lookup["l-x86iavx512-8-16-part0"] == "l-x86iavx512-8-16"
        assert lookup["l-x86iavx512-8-16-part1"] == "l-x86iavx512-8-16"


# ── print_load_test_report ───────────────────────────────────────────────


class TestPrintLoadTestReport:
    def _make_results(self, jobs, timed_out=False):
        return LoadTestResults(
            total_expected=len(jobs),
            completed_jobs=len(jobs),
            timed_out=timed_out,
            duration_seconds=120.0,
            jobs=jobs,
            run_ids=[1],
        )

    def test_all_pass(self, capsys):
        jobs = [
            JobResult("load-l-x86iavx512-8-16 (1)", "success", "l-x86iavx512-8-16"),
            JobResult("load-l-x86iavx512-8-16 (2)", "success", "l-x86iavx512-8-16"),
            JobResult("load-l-arm64g3-16-62 (1)", "success", "l-arm64g3-16-62"),
        ]
        result = print_load_test_report("test", "test-cluster", self._make_results(jobs))
        assert result is True

        captured = capsys.readouterr()
        assert "PASSED" in captured.out
        assert "FAILED" not in captured.out

    def test_some_failures(self, capsys):
        jobs = [
            JobResult("load-l-x86iavx512-8-16 (1)", "success", "l-x86iavx512-8-16"),
            JobResult("load-l-x86iavx512-8-16 (2)", "failure", "l-x86iavx512-8-16"),
        ]
        result = print_load_test_report("test", "test-cluster", self._make_results(jobs))
        assert result is False

        captured = capsys.readouterr()
        assert "FAILED" in captured.out

    def test_timeout_fails(self, capsys):
        jobs = [
            JobResult("load-l-x86iavx512-8-16 (1)", "success", "l-x86iavx512-8-16"),
        ]
        result = print_load_test_report(
            "test",
            "test-cluster",
            self._make_results(jobs, timed_out=True),
        )
        assert result is False

        captured = capsys.readouterr()
        assert "timed out" in captured.out

    def test_empty_results(self, capsys):
        result = print_load_test_report(
            "test",
            "test-cluster",
            self._make_results([]),
        )
        # No jobs = pass (edge case, but no failures)
        assert result is True

    def test_failed_job_details(self, capsys):
        jobs = [
            JobResult("load-l-x86iavx512-8-16 (1)", "failure", "l-x86iavx512-8-16"),
        ]
        print_load_test_report("test", "test-cluster", self._make_results(jobs))

        captured = capsys.readouterr()
        assert "Failed jobs" in captured.out
        assert "load-l-x86iavx512-8-16 (1)" in captured.out

    def test_report_shows_duration(self, capsys):
        results = LoadTestResults(
            total_expected=1,
            completed_jobs=1,
            timed_out=False,
            duration_seconds=3661.0,
            jobs=[JobResult("load-x (1)", "success", "x")],
            run_ids=[1],
        )
        print_load_test_report("test", "test-cluster", results)

        captured = capsys.readouterr()
        assert "61m01s" in captured.out

    def test_many_failures_truncated(self, capsys):
        """More than 20 failed jobs should be truncated in the report."""
        jobs = [JobResult(f"load-x ({i})", "failure", "x") for i in range(25)]
        print_load_test_report("test", "test-cluster", self._make_results(jobs))

        captured = capsys.readouterr()
        assert "and 5 more" in captured.out


# ── _get_filtered_runs ─────────────────────────────────────────────────


class TestGetFilteredRuns:
    @patch("load_test_monitor.run_cmd")
    def test_filters_by_creation_time(self, mock_run_cmd):
        not_before = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)
        mock_run_cmd.return_value = MagicMock(
            returncode=0,
            stdout=json.dumps(
                [
                    {"databaseId": 1, "createdAt": "2026-01-01T13:00:00Z", "status": "completed"},
                    {"databaseId": 2, "createdAt": "2025-12-31T10:00:00Z", "status": "completed"},
                ]
            ),
        )
        runs = _get_filtered_runs("test-branch", not_before)
        assert len(runs) == 1
        assert runs[0]["databaseId"] == 1

    @patch("load_test_monitor.run_cmd")
    def test_command_failure_is_distinct_from_empty_list(self, mock_run_cmd):
        mock_run_cmd.return_value = MagicMock(
            returncode=1,
            stderr="error",
            stdout="",
        )
        runs = _get_filtered_runs("branch", datetime.now(tz=UTC))
        assert runs is None

    @patch("load_test_monitor.run_cmd")
    def test_empty_stdout_returns_empty(self, mock_run_cmd):
        mock_run_cmd.return_value = MagicMock(
            returncode=0,
            stdout="  ",
        )
        runs = _get_filtered_runs("branch", datetime.now(tz=UTC))
        assert runs == []

    @patch("load_test_monitor.run_cmd")
    def test_missing_created_at_included(self, mock_run_cmd):
        mock_run_cmd.return_value = MagicMock(
            returncode=0,
            stdout=json.dumps(
                [
                    {"databaseId": 1, "createdAt": ""},
                    {"databaseId": 2},
                ]
            ),
        )
        runs = _get_filtered_runs("branch", datetime.now(tz=UTC))
        # Both should be included (missing/empty createdAt is not filtered out)
        assert len(runs) == 2

    @patch("load_test_monitor.run_cmd")
    def test_invalid_created_at_included(self, mock_run_cmd):
        mock_run_cmd.return_value = MagicMock(
            returncode=0,
            stdout=json.dumps(
                [
                    {"databaseId": 1, "createdAt": "not-a-date"},
                ]
            ),
        )
        runs = _get_filtered_runs("branch", datetime.now(tz=UTC))
        assert len(runs) == 1


# ── _collect_job_results ───────────────────────────────────────────────


class TestCollectJobResults:
    @patch("load_test_monitor.run_cmd")
    def test_collects_load_test_jobs(self, mock_run_cmd):
        mock_run_cmd.return_value = MagicMock(
            returncode=0,
            stdout=json.dumps(
                {
                    "jobs": [
                        {"name": "load-l-x86iavx512-8-16 (1)", "conclusion": "success"},
                        {"name": "load-l-x86iavx512-8-16 (2)", "conclusion": "failure"},
                    ],
                }
            ),
        )
        lookup = {"l-x86iavx512-8-16": "l-x86iavx512-8-16"}
        runs = [{"databaseId": 100}]
        jobs, run_ids = _collect_job_results(runs, lookup)
        assert len(jobs) == 2
        assert run_ids == [100]
        assert jobs[0].conclusion == "success"
        assert jobs[1].conclusion == "failure"

    @patch("load_test_monitor.run_cmd")
    def test_skips_non_load_test_jobs(self, mock_run_cmd):
        mock_run_cmd.return_value = MagicMock(
            returncode=0,
            stdout=json.dumps(
                {
                    "jobs": [
                        {"name": "build-image", "conclusion": "success"},
                        {"name": "load-l-x86iavx512-8-16 (1)", "conclusion": "success"},
                    ],
                }
            ),
        )
        lookup = {"l-x86iavx512-8-16": "l-x86iavx512-8-16"}
        jobs, _ = _collect_job_results([{"databaseId": 1}], lookup)
        assert len(jobs) == 1
        assert jobs[0].name == "load-l-x86iavx512-8-16 (1)"

    @patch("load_test_monitor.run_cmd")
    def test_handles_command_failure(self, mock_run_cmd):
        mock_run_cmd.return_value = MagicMock(
            returncode=1,
            stdout="",
        )
        jobs, run_ids = _collect_job_results([{"databaseId": 1}], {})
        assert jobs == []
        assert run_ids == [1]

    @patch("load_test_monitor.run_cmd")
    def test_unknown_runner_key_uses_key(self, mock_run_cmd):
        mock_run_cmd.return_value = MagicMock(
            returncode=0,
            stdout=json.dumps(
                {
                    "jobs": [
                        {"name": "load-unknown-runner (1)", "conclusion": "success"},
                    ],
                }
            ),
        )
        jobs, _ = _collect_job_results([{"databaseId": 1}], {})
        assert len(jobs) == 1
        assert jobs[0].runner_type == "unknown-runner"

    @patch("load_test_monitor.run_cmd")
    def test_missing_conclusion_defaults_unknown(self, mock_run_cmd):
        mock_run_cmd.return_value = MagicMock(
            returncode=0,
            stdout=json.dumps(
                {
                    "jobs": [{"name": "load-x (1)"}],
                }
            ),
        )
        jobs, _ = _collect_job_results([{"databaseId": 1}], {})
        assert jobs[0].conclusion == "unknown"


# ── _print_progress ────────────────────────────────────────────────────


class TestPrintProgress:
    @patch("load_test_monitor.run_cmd")
    def test_logs_progress(self, command, caplog):
        import logging

        first = [
            {},
            {"name": None},
            {"name": "setup"},
            {"name": "load-x (1)", "status": "completed", "conclusion": "failure"},
            {"name": "load-x (2)", "status": "completed", "conclusion": "cancelled"},
            {"name": "load-x (3)", "id": 3, "status": "in_progress", "runner_name": "runner-3"},
            {"name": "load-x (4)", "status": "waiting"},
        ]
        pages = [{"jobs": first}, {"jobs": [{"name": "load-y", "status": "queued"}] * 20}]
        command.return_value = MagicMock(returncode=0, stdout=json.dumps(pages))
        jobs = _get_progress_jobs(1, {})
        assert "--paginate" in command.call_args.args[0]
        assert "--slurp" in command.call_args.args[0]
        assert command.call_args.kwargs["timeout"] == 30
        with caplog.at_level(logging.INFO, logger="osdc-load-test"):
            _print_progress(jobs, 25, 600, details=True)
        assert "2/25 completed (cancelled=1, failure=1)" in caplog.text
        assert "1 running, 20 queued, 1 other pending, 1 unobserved" in caplog.text
        assert "Outstanding: y queued=20" in caplog.text
        assert "Job 3: load-x (3) status=in_progress runner=runner-3" in caplog.text
        assert "and 2 more outstanding jobs" in caplog.text


# ── wait_for_load_test ─────────────────────────────────────────────────


class TestWaitForLoadTest:
    def _alloc(self, label="l-x86iavx512-8-16", jobs=2):
        return RunnerAllocation(label, jobs, 1000, 0.5, False, False, 0)

    def _advance_on_sleep(self, clock, *poll_times):
        clock.time.return_value = 0
        times = iter(poll_times)

        def advance(seconds):
            clock.time.return_value = next(times) if poll_times else clock.time.return_value + seconds

        clock.sleep.side_effect = advance

    @patch("load_test_monitor._collect_job_results", return_value=([], [1, 2]))
    @patch("load_test_monitor._get_progress_jobs", return_value=[{"status": "queued"}])
    @patch("load_test_monitor._get_filtered_runs")
    @patch("load_test_monitor.time")
    def test_waiting_on_another_run_drops_finished_snapshot(self, clock, runs, sample, collect, caplog):
        self._advance_on_sleep(clock, 120, 150, 240, 300)
        name = yaml.safe_load(generate_workflow([], "", "test"))["name"]
        old = {"databaseId": 1, "name": name, "status": "in_progress"}
        new = {"databaseId": 2, "name": name, "status": "queued"}
        waiting = [old, {**new, "status": "completed"}]
        runs.side_effect = [[new], waiting, waiting, waiting, waiting]
        with caplog.at_level("INFO"):
            wait_for_load_test(branch_name("test"), datetime.now(tz=UTC), [self._alloc("x")], 5)
        sample.assert_called_once()
        assert caplog.text.count("actions/runs/1") == 1
        assert caplog.text.count("actions/runs/2") == 1
        assert caplog.text.count("Waiting for run 1 (in_progress)") == 2
        assert "Last progress sample" not in caplog.text
        assert collect.call_args.args[0] == waiting

    @patch("load_test_monitor._collect_job_results", return_value=([], []))
    @patch("load_test_monitor._get_progress_jobs")
    @patch("load_test_monitor._get_filtered_runs")
    @patch("load_test_monitor.time")
    def test_unmatched_workflow_reports_blocking_run(self, clock, runs, sample, collect, caplog):
        clock.time.return_value = 0
        runs.side_effect = [[{"databaseId": 7, "name": "Other", "status": s}] for s in ("queued", "completed")]
        with caplog.at_level("INFO"):
            wait_for_load_test("osdc-load-test-test", datetime.now(tz=UTC), [self._alloc()])
        assert "No run matches OSDC Load Test (test)" in caplog.text
        assert "Waiting for run 7 (queued)" in caplog.text
        assert "actions/runs/7" in caplog.text
        sample.assert_not_called()
        collect.assert_called_once()

    @patch("load_test_monitor._collect_job_results", return_value=([], []))
    @patch("load_test_monitor._get_progress_jobs")
    @patch("load_test_monitor._get_filtered_runs")
    @patch("load_test_monitor.time")
    def test_retry_due_sample_and_timestamp_after_fetch(self, clock, runs, sample, collect, caplog):
        active = [{"databaseId": 1, "name": "OSDC Load Test (test)", "status": "in_progress"}]
        # A failed list and an empty list must not defer the next due job sample.
        runs.side_effect = [active, None, [], active, active]
        self._advance_on_sleep(clock, 120, 150, 180, 240)

        def fetch(*args):
            clock.time.return_value += 15
            return []

        sample.side_effect = fetch
        with caplog.at_level("INFO"):
            wait_for_load_test("osdc-load-test-test", datetime.now(tz=UTC), [self._alloc()], 4)
        assert sample.call_count == 2
        assert caplog.text.count("No runs visible") == 1
        assert "[3m15s] Jobs:" in caplog.text
        assert "Last progress sample was 45s ago" in caplog.text

    @patch("load_test_monitor._collect_job_results", return_value=([], [1, 2, 3]))
    @patch("load_test_monitor._get_progress_jobs")
    @patch("load_test_monitor._get_filtered_runs")
    @patch("load_test_monitor.time")
    def test_progress_ignores_previous_and_unrelated_runs(self, clock, runs, sample, collect, caplog):
        self._advance_on_sleep(clock, 600, 720)
        name = "OSDC Load Test (test)"
        runs.return_value = [
            {"databaseId": 1, "name": name, "status": "completed"},
            {"databaseId": 2, "name": name, "status": "queued"},
            {"databaseId": 3, "name": "Other workflow", "status": "in_progress"},
        ]
        sample.return_value = [{"name": "load-x", "runner_type": "x", "status": "queued"}]
        with caplog.at_level("INFO"):
            wait_for_load_test("osdc-load-test-test", datetime.now(tz=UTC), [self._alloc("x", 1)], 12)
        assert "Jobs: 0/1 completed" in caplog.text
        assert "Outstanding: x queued=1" in caplog.text
        assert "No new job completions observed for 10m00s" in caplog.text
        assert [c.args[0] for c in sample.call_args_list] == [2, 2]
        assert collect.call_args.args[0] == runs.return_value

    @patch("load_test_monitor._collect_job_results", return_value=([], []))
    @patch("load_test_monitor._get_progress_jobs")
    @patch("load_test_monitor._get_filtered_runs")
    @patch("load_test_monitor.time")
    def test_new_run_resets_stall_and_snapshot(self, clock, runs, sample, collect, caplog):
        self._advance_on_sleep(clock, 600, 630, 750, 1230, 1350, 1380)
        name = "OSDC Load Test (branch)"
        old = {"databaseId": 1, "name": name, "status": "in_progress", "createdAt": "2026-01-01T00:00:00Z"}
        new = {"databaseId": 2, "name": name, "status": "pending", "createdAt": "2026-01-01T00:10:30Z"}
        runs.side_effect = [[old], [old], [new, old], [old, new], [new, old], [old, new], [old, new]]
        done = [{"status": "completed", "conclusion": "success"}]
        queued = [{"id": 42, "name": "load-x", "runner_type": "x", "status": "queued"}]
        sample.side_effect = [done, done, ValueError("502"), queued, queued, ValueError("502")]
        with caplog.at_level("INFO"):
            wait_for_load_test("branch", datetime.now(tz=UTC), [self._alloc("x")], 23)
        assert [c.args[0] for c in sample.call_args_list] == [1, 1, 2, 2, 2, 2]
        assert caplog.text.count("No new job completions observed for 10m00s") == 2
        assert "Last progress sample was 2m30s ago" in caplog.text
        assert caplog.text.count("Job 42: load-x") == 2

    @patch("load_test_monitor.run_cmd")
    @patch("load_test_monitor._get_filtered_runs")
    @patch("load_test_monitor.time")
    def test_stall_logs_once_until_progress_resumes(self, clock, runs, command, caplog):
        runs.return_value = [{"databaseId": 1, "name": "OSDC Load Test (branch)", "status": "in_progress"}]
        self._advance_on_sleep(clock)
        queued = {"id": 12, "name": "load-x-part0 (2)", "status": "queued"}
        done = {"id": 11, "name": "load-x (1)", "status": "completed", "conclusion": "success"}
        waiting = MagicMock(returncode=0, stdout=json.dumps([{"jobs": [queued]}]))
        partial = MagicMock(returncode=0, stdout=json.dumps([{"jobs": [done, queued]}]))
        # The final report uses gh run view, independently of the last progress sample.
        final = MagicMock(returncode=0, stdout=json.dumps({"jobs": [done]}))
        command.side_effect = [waiting] * 7 + [partial] * 6 + [final]
        with caplog.at_level("INFO"):
            result = wait_for_load_test("branch", datetime.now(tz=UTC), [self._alloc("x")], timeout_minutes=26)
        assert runs.call_count == 53  # Every 30s plus the final report.
        assert command.call_count == 14  # Every 2m plus the original final collection.
        assert command.call_args.args[0][:3] == ["gh", "run", "view"]
        assert "Last progress sample was 2m00s ago" in caplog.text
        assert caplog.text.count("No new job completions observed for 10m00s") == 2
        assert caplog.text.count("Outstanding: x queued=1") == 3
        assert "Job 12: load-x-part0 (2) status=queued runner=unassigned" in caplog.text
        assert result.timed_out
        assert result.completed_jobs == 1
        assert result.jobs == [JobResult("load-x (1)", "success", "x")]

    @pytest.mark.parametrize(("elapsed", "returncode"), [(8, 0), (8, 1), (30, None)])
    @patch("load_test_monitor.run_cmd")
    @patch("load_test_monitor._get_filtered_runs")
    @patch("load_test_monitor.time")
    def test_sampling_preserves_poll_interval(self, clock, runs, command, elapsed, returncode, caplog):
        self._advance_on_sleep(clock)
        runs.side_effect = [
            [{"databaseId": 1, "name": "OSDC Load Test (branch)", "status": state}]
            for state in ("in_progress", "completed")
        ]

        def respond(args, **kwargs):
            if args[1] == "api":
                clock.time.return_value += elapsed
                if returncode is None:
                    raise subprocess.TimeoutExpired("gh api", kwargs["timeout"])
                return MagicMock(returncode=returncode, stdout='[{"jobs": []}]', stderr="unavailable")
            assert args[1:3] == ["run", "view"]
            return MagicMock(returncode=0, stdout='{"jobs": [{"name": "load-x", "conclusion": "success"}]}')

        command.side_effect = respond
        result = wait_for_load_test("branch", datetime.now(tz=UTC), [self._alloc("x", 1)], 1)
        assert result.duration_seconds == 30
        assert not result.timed_out
        assert result.jobs == [JobResult("load-x", "success", "x")]
        assert ("Load test progress unavailable for run 1" in caplog.text) == (returncode != 0)

    @patch("load_test_monitor._collect_job_results")
    @patch("load_test_monitor._get_filtered_runs")
    @patch("load_test_monitor.time")
    def test_all_completed(self, mock_time, mock_get_runs, mock_collect):
        # time.time() calls: deadline(79), start_time(80), while-check(88), duration(104)
        mock_time.time.side_effect = [100.0, 100.0, 100.0, 160.0]
        mock_time.sleep = MagicMock()

        mock_get_runs.return_value = [
            {"databaseId": 1, "status": "completed"},
        ]
        mock_collect.return_value = (
            [JobResult("load-l-x86iavx512-8-16 (1)", "success", "l-x86iavx512-8-16")],
            [1],
        )

        allocs = [self._alloc(jobs=1)]
        result = wait_for_load_test(
            "branch",
            datetime.now(tz=UTC),
            allocs,
            timeout_minutes=10,
        )
        assert result.timed_out is False
        assert result.completed_jobs == 1
        assert result.total_expected == 1

    @patch("load_test_monitor._collect_job_results")
    @patch("load_test_monitor._get_filtered_runs")
    @patch("load_test_monitor.time")
    def test_timeout(self, mock_time, mock_get_runs, mock_collect):
        # time.time() calls: deadline(79), start_time(80), while-check(88) past deadline, duration(120)
        mock_time.time.side_effect = [100.0, 100.0, 99999.0, 99999.0]
        mock_time.sleep = MagicMock()

        mock_get_runs.return_value = [
            {"databaseId": 1, "status": "in_progress"},
        ]
        mock_collect.return_value = ([], [1])

        allocs = [self._alloc(jobs=2)]
        result = wait_for_load_test(
            "branch",
            datetime.now(tz=UTC),
            allocs,
            timeout_minutes=1,
        )
        assert result.timed_out is True

    @patch("load_test_monitor._collect_job_results")
    @patch("load_test_monitor._get_filtered_runs")
    @patch("load_test_monitor.time")
    def test_no_runs_then_completed(self, mock_time, mock_get_runs, mock_collect):
        # Iteration 1: no runs, sleep. Iteration 2: completed.
        # time.time() calls: deadline(79), start(80), while#1(88), while#2(88), duration(104)
        mock_time.time.side_effect = [100.0, 100.0, 100.0, 100.0, 160.0]
        mock_time.sleep = MagicMock()

        mock_get_runs.side_effect = [
            [],  # first poll: no runs
            [{"databaseId": 1, "status": "completed"}],  # second poll
        ]
        mock_collect.return_value = (
            [JobResult("load-x (1)", "success", "x")],
            [1],
        )

        allocs = [self._alloc(jobs=1)]
        result = wait_for_load_test(
            "branch",
            datetime.now(tz=UTC),
            allocs,
            timeout_minutes=10,
        )
        assert result.timed_out is False
        assert result.completed_jobs == 1
        mock_time.sleep.assert_called()

    @patch("load_test_monitor._collect_job_results")
    @patch("load_test_monitor._get_filtered_runs")
    @patch("load_test_monitor.time")
    def test_timeout_with_no_runs(self, mock_time, mock_get_runs, mock_collect):
        """Timeout when no runs were ever found returns empty results."""
        # time.time() calls: deadline(79), start(80), while-check(88) past deadline, duration(120)
        mock_time.time.side_effect = [100.0, 100.0, 99999.0, 99999.0]
        mock_time.sleep = MagicMock()
        mock_get_runs.return_value = []  # no runs at timeout

        allocs = [self._alloc(jobs=2)]
        result = wait_for_load_test(
            "branch",
            datetime.now(tz=UTC),
            allocs,
            timeout_minutes=1,
        )
        assert result.timed_out is True
        assert result.completed_jobs == 0
        assert result.jobs == []
        mock_collect.assert_not_called()
