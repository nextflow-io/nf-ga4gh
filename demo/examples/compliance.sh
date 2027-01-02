# Is this TES server compliant? GA4GH's own tests, sent to it by the
# OpenAPI test runner (github.com/ga4gh/openapi-test-runner). About a minute:
# some tests wait for a task to finish.
server=${1:-http://localhost:8000/}
report=~/compliance-report.json

cd /opt/compliance
echo "Testing $server against TES 1.1.0"
# The page's Pause button makes this file. Before each test the runner waits for it to go:
# not during one, as some tests give a task only so long to finish.
paused=~/.compliance-paused
rm -f $paused
PYTHONPATH=lib python3 -u -c '
import os, sys, time
from compliance_suite.cli import main
from compliance_suite.job_runner import JobRunner

paused, test = sys.argv.pop(1), JobRunner.initialize_test
def when_allowed(self, file):
    since = time.time()
    while os.path.exists(paused): time.sleep(0.2)
    if time.time() - since > 0.1: print(f"Waited {time.time() - since:.0f} s before {file}")
    test(self, file)
JobRunner.initialize_test = when_allowed
main()' "$paused" report \
  --server "$server" --version 1.1.0 --output_path /tmp 2>&1 |
  tee /tmp/compliance.log | sed -n 's#.*Compliance Test-[0-9]* for tests/\(.*\).yml \([a-z]*\).*#  \1 \2#p'
mv /tmp/report.json $report || { tail /tmp/compliance.log; exit 1; }

jq -r '"\([.phases[] | select(.status == "PASS")] | length) of \(.phases | length) tests passed, with \(.summary.passed) checks"' $report
echo "The full report is in $report"
