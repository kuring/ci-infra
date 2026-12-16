"""Load test monitoring: polls GitHub Actions runs and reports results."""

from __future__ import annotations

import json
import logging
import re
import subprocess
import time
from collections import Counter
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import TYPE_CHECKING

from run import CANARY_REPO, POLL_INTERVAL_SECONDS, format_duration, run_cmd
from workflow_generator import sanitize_job_key

if TYPE_CHECKING:
    from distribution import RunnerAllocation

log = logging.getLogger("osdc-load-test")

DEFAULT_TIMEOUT_MINUTES = 120
PROGRESS_INTERVAL = 120
PROGRESS_FETCH_TIMEOUT = 30
STALL_INTERVAL = 600


@dataclass
class JobResult:
    """Result of a single load test job."""

    name: str
    conclusion: str
    runner_type: str


@dataclass
class LoadTestResults:
    """Aggregated load test results."""

    total_expected: int
    completed_jobs: int
    timed_out: bool
    duration_seconds: float
    jobs: list[JobResult] = field(default_factory=list)
    run_ids: list[int] = field(default_factory=list)


def parse_runner_type(job_name: str) -> str | None:
    """Extract runner type from a load test job name.

    Job names follow the pattern: 'load-{sanitized_label} ({index})'
    Returns the sanitized label, or None if the name doesn't match.
    """
    m = re.match(r"^load-(.+?)(?:\s*\(\d+\))?$", job_name)
    return m.group(1) if m else None


def _build_label_lookup(
    allocations: list[RunnerAllocation],
) -> dict[str, str]:
    """Build a mapping from sanitized job key to original OSDC label.

    Also maps part-suffixed keys (e.g., 'l-x86iavx512-8-16-part0') back to
    the original OSDC label, so that split jobs are correctly attributed.
    """
    lookup: dict[str, str] = {}
    for a in allocations:
        key = sanitize_job_key(a.osdc_label)
        lookup[key] = a.osdc_label
        # Pre-populate part-suffixed keys for split jobs (up to 10 parts)
        for i in range(10):
            lookup[f"{key}-part{i}"] = a.osdc_label
    return lookup


def wait_for_load_test(
    branch: str,
    pr_created_at: datetime,
    allocations: list[RunnerAllocation],
    timeout_minutes: int = DEFAULT_TIMEOUT_MINUTES,
) -> LoadTestResults:
    """Poll for load test workflow completion with per-type progress tracking."""
    total_expected = sum(a.job_count for a in allocations)
    label_lookup = _build_label_lookup(allocations)
    deadline = time.time() + timeout_minutes * 60
    start_time = time.time()

    log.info(
        "Waiting for %d jobs (timeout: %d min)...",
        total_expected,
        timeout_minutes,
    )

    workflow_name = f"OSDC Load Test ({branch.removeprefix('osdc-load-test-')})"
    logged_run_ids = set()
    progress_run_id = None
    next_sample = next_notice = start_time
    last_sample = None
    while (now := time.time()) < deadline:
        runs = _get_filtered_runs(branch, pr_created_at)
        if not runs:
            if runs is not None and now >= next_notice:
                log.info("No runs visible after %s", format_duration(now - start_time))
                next_notice = now + PROGRESS_INTERVAL
            time.sleep(POLL_INTERVAL_SECONDS)
            continue

        # Every run can block completion, but only the latest load test gets job samples.
        for run in runs:
            run_id = run["databaseId"]
            if run_id not in logged_run_ids:
                logged_run_ids.add(run_id)
                log.info("  Workflow run: https://github.com/%s/actions/runs/%s", CANARY_REPO, run_id)
                next_notice = now

        current = max(
            (r for r in runs if r.get("name") == workflow_name),
            key=lambda r: (r.get("createdAt") or "", r["databaseId"]),
            default=None,
        )
        if current and current["databaseId"] != progress_run_id:
            progress_run_id = current["databaseId"]
            next_sample = last_progress = now
            last_sample = None
            most_completed = 0
            stalled = False

        can_sample = current is not None and current.get("status") != "completed"
        if not can_sample:
            last_sample = None
            if now >= next_notice:
                if not current:
                    log.warning("No run matches %s on %s", workflow_name, branch)
                for run in runs:
                    if run.get("status") != "completed":
                        log.info("Waiting for run %s (%s): %s", run["databaseId"], run.get("status"), run.get("name"))
                next_notice = now + PROGRESS_INTERVAL

        # Check if all runs are completed
        all_done = all(r.get("status") == "completed" for r in runs)
        if not all_done:
            # Sampling shares the poll interval, even when the request times out.
            next_poll = now + POLL_INTERVAL_SECONDS
            if can_sample and now >= next_sample:
                next_sample = now + PROGRESS_INTERVAL
                try:
                    snapshot = _get_progress_jobs(progress_run_id, label_lookup)
                except (OSError, subprocess.SubprocessError, ValueError, KeyError, TypeError) as exc:
                    log.warning("Load test progress unavailable for run %s: %s", progress_run_id, exc)
                else:
                    now = time.time()
                    last_sample = now - start_time, snapshot
                    completed = sum(job.get("status") == "completed" for job in snapshot)
                    if completed > most_completed:
                        most_completed, last_progress, stalled = completed, now, False
                    warn = not stalled and now - last_progress >= STALL_INTERVAL and completed < total_expected
                    if warn:
                        log.warning("No new job completions observed for %s", format_duration(now - last_progress))
                        stalled = True
                    _print_progress(snapshot, total_expected, now - start_time, details=warn)
            time.sleep(max(0, next_poll - time.time()))
            continue

        # All runs completed -- collect job details
        jobs, run_ids = _collect_job_results(runs, label_lookup)
        duration = time.time() - start_time
        log.info(
            "All runs completed in %s. Collected %d jobs.",
            format_duration(duration),
            len(jobs),
        )
        return LoadTestResults(
            total_expected=total_expected,
            completed_jobs=len(jobs),
            timed_out=False,
            duration_seconds=duration,
            jobs=jobs,
            run_ids=run_ids,
        )

    # Timeout
    duration = time.time() - start_time
    log.warning("Timeout reached after %s!", format_duration(duration))
    if last_sample is not None:
        sampled_at, snapshot = last_sample
        log.warning("Last progress sample was %s ago", format_duration(duration - sampled_at))
        _print_progress(snapshot, total_expected, sampled_at, details=True)
    runs = _get_filtered_runs(branch, pr_created_at)
    jobs, run_ids = _collect_job_results(runs, label_lookup) if runs else ([], [])

    return LoadTestResults(
        total_expected=total_expected,
        completed_jobs=len(jobs),
        timed_out=True,
        duration_seconds=duration,
        jobs=jobs,
        run_ids=run_ids,
    )


def _get_filtered_runs(
    branch: str,
    not_before: datetime,
) -> list[dict] | None:
    """Get runs created at or after not_before, or None if listing failed."""
    result = run_cmd(
        [
            "gh",
            "run",
            "list",
            "--repo",
            CANARY_REPO,
            "--branch",
            branch,
            "--json",
            "databaseId,status,conclusion,name,createdAt",
        ],
        check=False,
    )
    if result.returncode != 0:
        log.warning("Could not list runs: %s", result.stderr.strip())
        return None

    all_runs = json.loads(result.stdout) if result.stdout.strip() else []
    filtered = []
    for r in all_runs:
        created = r.get("createdAt", "")
        if not created:
            filtered.append(r)
            continue
        try:
            created_dt = datetime.fromisoformat(created.replace("Z", "+00:00"))
            if created_dt >= not_before:
                filtered.append(r)
        except (ValueError, TypeError):
            filtered.append(r)
    return filtered


def _collect_job_results(
    runs: list[dict],
    label_lookup: dict[str, str],
) -> tuple[list[JobResult], list[int]]:
    """Fetch job details from completed runs."""
    jobs: list[JobResult] = []
    run_ids: list[int] = []

    for run in runs:
        run_id = run["databaseId"]
        run_ids.append(run_id)

        result = run_cmd(
            [
                "gh",
                "run",
                "view",
                str(run_id),
                "--repo",
                CANARY_REPO,
                "--json",
                "jobs",
            ],
            check=False,
        )
        if result.returncode != 0 or not result.stdout.strip():
            continue

        run_data = json.loads(result.stdout)
        for job in run_data.get("jobs", []):
            name = job.get("name", "")
            runner_key = parse_runner_type(name)
            if runner_key is None:
                # Skip non-load-test system jobs
                continue
            conclusion = job.get("conclusion", "unknown")
            runner_type = label_lookup.get(runner_key, runner_key)
            jobs.append(
                JobResult(
                    name=name,
                    conclusion=conclusion,
                    runner_type=runner_type,
                )
            )

    return jobs, run_ids


def _get_progress_jobs(run_id: int, label_lookup: dict[str, str]) -> list[dict]:
    """Read runner assignments for diagnostics only, independently of the final report."""
    endpoint = f"repos/{CANARY_REPO}/actions/runs/{run_id}/jobs?per_page=100"
    result = run_cmd(["gh", "api", "--paginate", "--slurp", endpoint], check=False, timeout=PROGRESS_FETCH_TIMEOUT)
    if result.returncode:
        raise ValueError(result.stderr.strip() or f"gh api exited with status {result.returncode}")
    jobs = []
    for page in json.loads(result.stdout):
        for job in page["jobs"]:
            name = job.get("name") if isinstance(job, dict) else None
            key = parse_runner_type(name) if isinstance(name, str) else None
            if key is not None:
                job["runner_type"] = label_lookup.get(key, key)
                jobs.append(job)
    return jobs


def _print_progress(jobs: list[dict], total_expected: int, elapsed: float, *, details: bool = False) -> None:
    """Report observed states separately from jobs GitHub has not returned."""
    counts = Counter(j.get("status") for j in jobs)
    conclusions = Counter(j.get("conclusion") or "unknown" for j in jobs if j.get("status") == "completed")
    log.info(
        "[%s] Jobs: %d/%d completed (%s), %d running, %d queued, %d other pending, %d unobserved",
        format_duration(elapsed),
        counts["completed"],
        total_expected,
        ", ".join(f"{key}={value}" for key, value in sorted(conclusions.items())) or "none",
        counts["in_progress"],
        counts["queued"],
        len(jobs) - counts["completed"] - counts["in_progress"] - counts["queued"],
        max(0, total_expected - len(jobs)),
    )
    if details:
        pending = [j for j in jobs if j.get("status") != "completed"]
        by_type = Counter((j["runner_type"], j.get("status") or "unknown") for j in pending)
        for (label, status), count in sorted(by_type.items()):
            log.warning("Outstanding: %s %s=%d", label, status, count)
        for job in pending[:20]:
            log.warning(
                "Job %s: %s status=%s runner=%s",
                job.get("id"),
                job["name"],
                job.get("status"),
                job.get("runner_name") or "unassigned",
            )
        if len(pending) > 20:
            log.warning("... and %d more outstanding jobs", len(pending) - 20)


def print_load_test_report(
    cluster_id: str,
    cluster_name: str,
    results: LoadTestResults,
) -> bool:
    """Print the load test summary report. Returns True if all jobs passed."""
    now = datetime.now(tz=UTC).strftime("%Y-%m-%d %H:%M UTC")
    overall_pass = True

    print("\n")
    print("=" * 70)
    print("  OSDC Load Test Results")
    print("=" * 70)
    print(f"  Cluster:  {cluster_id} ({cluster_name})")
    print(f"  Date:     {now}")
    print(f"  Duration: {format_duration(results.duration_seconds)}")
    print(f"  Jobs:     {results.completed_jobs}/{results.total_expected}")
    if results.timed_out:
        print("  WARNING:  Test timed out!")
        overall_pass = False
    print()

    # Group jobs by runner type
    by_type: dict[str, list[JobResult]] = {}
    for job in results.jobs:
        by_type.setdefault(job.runner_type, []).append(job)

    # Summary table
    print(f"  {'Runner Type':<40s} {'Pass':>6s} {'Fail':>6s} {'Total':>6s}")
    print(f"  {'-' * 40} {'-' * 6} {'-' * 6} {'-' * 6}")

    for runner_type in sorted(by_type):
        jobs = by_type[runner_type]
        passed = sum(1 for j in jobs if j.conclusion == "success")
        failed = len(jobs) - passed
        if failed > 0:
            overall_pass = False
        icon = "\u2713" if failed == 0 else "\u2717"
        print(
            f"  {icon} {runner_type:<38s} {passed:>6d} {failed:>6d} {len(jobs):>6d}",
        )

    print()

    # Failed job details
    failed_jobs = [j for j in results.jobs if j.conclusion != "success"]
    if failed_jobs:
        print(f"  Failed jobs ({len(failed_jobs)}):")
        for job in failed_jobs[:20]:
            print(f"    \u2717 {job.name} ({job.conclusion})")
        if len(failed_jobs) > 20:
            print(f"    ... and {len(failed_jobs) - 20} more")
        print()

    # Overall verdict
    if overall_pass:
        print("  Overall: PASSED")
    else:
        print("  Overall: FAILED")
    print("=" * 70)
    print()

    return overall_pass
