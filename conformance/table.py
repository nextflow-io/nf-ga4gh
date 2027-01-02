#!/usr/bin/env python3
"""
Make a Markdown table from the results of ga4gh_conformance.py --json.

Usage: table.py FILE.json...
"""

import json
import sys

MARKS = {("pass", "required"): "✅", ("pass", "optional"): "✅", ("fail", "required"): "❌", ("fail", "optional"): "➖"}


def cell(text):
    return str(text).replace("\\", "\\\\").replace("|", "\\|").replace("<", "&lt;").replace("`", "'")


def main():
    results = []
    for path in sys.argv[1:]:
        with open(path) as fh:
            results.append(json.load(fh))
    if not results:
        sys.exit(__doc__)
    print("# What GA4GH servers do\n")
    print("Each week, [ga4gh_conformance.py](https://github.com/nextflow-io/nf-ga4gh/tree/main/conformance) "
          "runs small tasks on TES servers and reads files from DRS servers. This is what it saw, with the versions "
          "and settings that nf-ga4gh is tested with. It isn't a certificate, and says nothing of how well a server "
          "does its work.\n")
    print("✅ does it · ❌ doesn't, though the spec requires it · ➖ doesn't, and it is optional or the spec isn't clear "
          "· blank: not checked\n")
    for api, title in (("tes", "Task Execution Service (TES)"), ("drs", "Data Repository Service (DRS)")):
        servers = sorted((r for r in results if r["api"] == api), key=lambda r: r["name"].lower())
        if not servers:
            continue
        print(f"## {title}\n")
        print("| | " + " | ".join(cell(s["name"]) for s in servers) + " |")
        print("|---|" + ":-:|" * len(servers))
        print("| Version of the API | " + " | ".join(cell(s["version"] or "") for s in servers) + " |")
        checks = {c["id"]: c for s in servers for c in s["checks"]}
        seen = [{c["id"]: c for c in s["checks"]} for s in servers]
        for id, check in checks.items():
            marks = [MARKS.get((s[id]["status"], s[id]["level"]), "") if id in s else "" for s in seen]
            print(f"| {cell(check['title'])} | " + " | ".join(marks) + " |")
        print()
        notes = [(s["name"], c) for s in servers for c in s["checks"] if c["status"] == "fail"]
        if notes:
            print("<details><summary>What was seen</summary>\n")
            for name, c in notes:
                print(f"- **{cell(name)}**, {cell(c['title'])}: {cell(c['detail'])}")
            print("\n</details>\n")
    print(f"Checked on {max(r['date'] for r in results)[:10]}. Is something wrong here? Please "
          "[open an issue](https://github.com/nextflow-io/nf-ga4gh/issues/new).")


if __name__ == "__main__":
    main()
