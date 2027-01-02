#!/usr/bin/env python3
"""
Verify a run of the TES conformance pipeline (main.nf) against the TES
server that executed it.

For every task in the Nextflow trace file this checks:

  * Nextflow's view   -- status, exit code and attempt number
  * the server's view -- `GET /v1/tasks/{native_id}?view=FULL`: the task
                         exists, its state matches, and the exit code in the
                         *last* executor log of the *last* task log (the
                         authoritative one per the TES spec) agrees with the
                         exit code Nextflow reported
  * outputs           -- as TES 1.1 has them: with wildcards in an output's
                         `path`, its `url` is a directory and `path_prefix`
                         is set; without, its `url` is that of the file
  * tags              -- global `tes.tags` merged with process `resourceLabels`

Usage: verify.py <trace.tsv> <tes-endpoint>

Only the Python standard library is used, so this runs on any CI runner.
Set TES_USER/TES_PASSWORD for HTTP Basic auth, or TES_TOKEN for a bearer
token, if the server requires it.
"""

import base64
import csv
import json
import os
import sys
import urllib.request

failures = []


def check(cond, msg):
    print(f"  [{'PASS' if cond else 'FAIL'}] {msg}")
    if not cond:
        failures.append(msg)
    return cond


def get_task(endpoint, task_id):
    req = urllib.request.Request(f"{endpoint}/v1/tasks/{task_id}?view=FULL")
    if os.environ.get("TES_TOKEN"):
        req.add_header("Authorization", f"Bearer {os.environ['TES_TOKEN']}")
    elif os.environ.get("TES_USER"):
        creds = f"{os.environ['TES_USER']}:{os.environ.get('TES_PASSWORD', '')}"
        req.add_header("Authorization", "Basic " + base64.b64encode(creds.encode()).decode())
    with urllib.request.urlopen(req, timeout=30) as resp:
        return json.load(resp)


def last_exit_code(task):
    """Exit code of the last executor log of the last task log (TES spec)."""
    logs = task.get("logs") or []
    exec_logs = (logs[-1].get("logs") or []) if logs else []
    return exec_logs[-1].get("exit_code") if exec_logs else None


def output_problem(output):
    """What an output has wrong, by the TES 1.1 spec of `path` and `url`, or None."""
    path, url, prefix = output["path"], output["url"], output.get("path_prefix")
    name = path.rsplit("/", 1)[-1]
    if any(c in path for c in "*?["):
        if not prefix or not path.startswith(prefix):
            return f"{path} has the path_prefix {prefix!r}"
        if url.rstrip("/").endswith("/" + name):
            return f"{path} has a file as its url: {url}"
    elif not url.endswith("/" + name):
        return f"{path} doesn't have the file as its url: {url}"
    return None


def main():
    if len(sys.argv) != 3:
        sys.exit(__doc__)
    trace_file, endpoint = sys.argv[1], sys.argv[2].rstrip("/")

    with open(trace_file, newline="") as fh:
        rows = list(csv.DictReader(fh, delimiter="\t"))
    by_tag = {}
    for row in rows:
        by_tag.setdefault(row["tag"], []).append(row)
    for tag_rows in by_tag.values():
        tag_rows.sort(key=lambda r: int(r["attempt"]))

    # tag -> list of (nextflow status, exit code, TES state) per attempt
    expected = {
        "success":   [("COMPLETED", 0, "COMPLETE")],
        "consume":   [("COMPLETED", 0, "COMPLETE")],
        "exit-code": [("FAILED", 42, "EXECUTOR_ERROR")],
        "retry":     [("FAILED", 7, "EXECUTOR_ERROR"),
                      ("FAILED", 7, "EXECUTOR_ERROR"),
                      ("COMPLETED", 0, "COMPLETE")],
        "brace":     [("COMPLETED", 0, "COMPLETE")],
        "optional":  [("COMPLETED", 0, "COMPLETE")],
        "directory": [("COMPLETED", 0, "COMPLETE")],
        "undeclared": [("COMPLETED", 0, "COMPLETE")],
        # outputs written to its storeDir; Nextflow fails it if they aren't there
        "store":     [("COMPLETED", 0, "COMPLETE")],
    }
    expected_tags = {
        "success": {"nf_ga4gh_suite": "tes-conformance", "nf_ga4gh_test": "success", "cost": "42"},
        "consume": {"nf_ga4gh_suite": "tes-conformance"},
    }

    print(f"Verifying {len(rows)} task(s) from {trace_file} against {endpoint}\n")
    native_ids = [r["native_id"] for r in rows]
    check(len(set(native_ids)) == len(native_ids), "every task attempt has a distinct TES task ID")

    for tag, attempts in expected.items():
        print(f"\n{tag}:")
        actual = by_tag.get(tag, [])
        if not check(len(actual) == len(attempts), f"{len(attempts)} attempt(s) recorded (got {len(actual)})"):
            continue
        for i, (row, (nf_status, exit_code, tes_state)) in enumerate(zip(actual, attempts), start=1):
            label = f"attempt {i} [{row['native_id']}]"
            check(int(row["attempt"]) == i, f"{label}: attempt number is {i}")
            check(row["status"] == nf_status, f"{label}: Nextflow status {row['status']} == {nf_status}")
            check(row["exit"] == str(exit_code), f"{label}: Nextflow exit {row['exit']} == {exit_code}")
            if not check(row["native_id"] not in ("", "-"), f"{label}: trace native_id is the TES task ID"):
                continue
            try:
                task = get_task(endpoint, row["native_id"])
            except Exception as e:  # noqa: BLE001 -- report any failure to fetch
                check(False, f"{label}: fetch task from TES server ({e})")
                continue
            check(task.get("state") == tes_state, f"{label}: TES state {task.get('state')} == {tes_state}")
            server_exit = last_exit_code(task)
            check(server_exit == exit_code,
                  f"{label}: last executor log exit_code {server_exit} == Nextflow exit {exit_code}")
            if len(task.get("logs") or []) > 1:
                print(f"  [INFO] {label}: server reports {len(task['logs'])} task logs (server-side retries)")
            problems = [p for p in map(output_problem, task.get("outputs") or []) if p]
            check(not problems, f"{label}: outputs are as TES has them" + "".join(f"; {p}" for p in problems))
            for key, value in expected_tags.get(tag, {}).items():
                got = (task.get("tags") or {}).get(key)
                check(got == value, f"{label}: TES tag {key}={got!r} == {value!r}")

    print()
    if failures:
        print(f"{len(failures)} check(s) FAILED")
        sys.exit(1)
    print("All TES conformance checks passed")


if __name__ == "__main__":
    main()
