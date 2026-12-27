# Is this TES server compliant? GA4GH's own tests, sent to Funnel by the
# OpenAPI test runner (github.com/ga4gh/openapi-test-runner). About a minute:
# some tests wait for a task to finish.
server=${1:-http://localhost:8000/}
report=~/compliance-report.json

cd /opt/compliance
echo "Testing $server against TES 1.1.0"
PYTHONPATH=lib python3 -u -m compliance_suite.cli report \
  --server "$server" --version 1.1.0 --output_path /tmp 2>&1 |
  tee /tmp/compliance.log | sed -n 's#.*Compliance Test-[0-9]* for tests/\(.*\).yml \([a-z]*\).*#  \1 \2#p'
mv /tmp/report.json $report || { tail /tmp/compliance.log; exit 1; }

jq -r '"\([.phases[] | select(.status == "PASS")] | length) of \(.phases | length) tests passed, with \(.summary.passed) checks"' $report
echo "The full report is in $report"
