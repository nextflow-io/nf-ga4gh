#!/usr/bin/env python3
"""
Check what a GA4GH TES or DRS server does, not only the shape of its answers.

  ga4gh_conformance.py tes http://localhost:8000
  ga4gh_conformance.py drs https://nci-crdc.datacommons.io --object <ID>

One file, Python 3.8 or later, nothing to install. See README.md next to it.

Exits with 0 if every required check passed, 1 if one failed, and 2 if the
server couldn't be checked at all.
"""

import argparse
import base64
import hashlib
import json
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid

REQUIRED, OPTIONAL = "required", "optional"
TERMINAL = {"COMPLETE", "EXECUTOR_ERROR", "SYSTEM_ERROR", "CANCELED", "PREEMPTED"}
RFC3339 = re.compile(r"^\d{4}-\d\d-\d\d[Tt]\d\d:\d\d:\d\d(\.\d+)?([Zz]|[+-]\d\d:\d\d)$")


class Failed(Exception):
    """A check that didn't pass, with what was seen."""


class Skipped(Exception):
    """A check that couldn't be made, with why."""


def expect(condition, message):
    if not condition:
        raise Failed(message)


def short(value, size=160):
    text = value if isinstance(value, str) else json.dumps(value)
    text = " ".join(text.split())
    return text if len(text) <= size else text[:size] + "…"


class Answer:
    def __init__(self, status, headers, body):
        self.status, self.headers, self.body = status, headers, body

    def json(self):
        try:
            return json.loads(self.body)
        except ValueError:
            raise Failed(f"not JSON (HTTP {self.status}): {short(self.body.decode(errors='replace'))}")


class SameHostRedirects(urllib.request.HTTPRedirectHandler):
    """Doesn't take the Authorization header along to another host."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        new = super().redirect_request(req, fp, code, msg, headers, newurl)
        if new and urllib.parse.urlsplit(newurl).netloc != urllib.parse.urlsplit(req.full_url).netloc:
            new.headers.pop("Authorization", None)
        return new


opener = urllib.request.build_opener(SameHostRedirects)


def request(method, url, body=None, headers=None, limit=None, timeout=60):
    """Any HTTP status is an answer. Only no answer at all is an error."""
    headers = dict(headers or {})
    headers.setdefault("User-Agent", "ga4gh-conformance")
    data = None
    if body is not None:
        data = json.dumps(body).encode()
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with opener.open(req, timeout=timeout) as resp:
            return Answer(resp.status, resp.headers, resp.read(limit) if limit else resp.read())
    except urllib.error.HTTPError as e:
        return Answer(e.code, e.headers, e.read())


def auth_headers(args):
    token, user = os.environ.get("GA4GH_TOKEN"), args.user
    if token:
        return {"Authorization": f"Bearer {token}"}
    if user:
        pair = f"{user}:{os.environ.get('GA4GH_PASSWORD', '')}".encode()
        return {"Authorization": "Basic " + base64.b64encode(pair).decode()}
    return {}


class Report:
    def __init__(self, api, args):
        self.api, self.server, self.name = api, args.server, args.name
        self.version, self.software, self.results = None, None, []

    def check(self, id, title, run, level=REQUIRED):
        try:
            detail, status = run() or "", "pass"
        except Failed as e:
            detail, status = str(e), "fail"
        except Skipped as e:
            detail, status = str(e), "skip"
        except Exception as e:  # noqa: BLE001 -- no answer, or one of an unexpected shape
            detail, status = f"{type(e).__name__}: {e}", "fail"
        self.results.append({"id": id, "title": title, "level": level, "status": status, "detail": detail})
        mark = {"pass": "PASS", "fail": "FAIL" if level == REQUIRED else "MISS", "skip": "SKIP"}[status]
        print(f"[{mark}] {title}" + (f"\n       {detail}" if detail else ""), flush=True)
        return status == "pass"

    def count(self, status, level=None):
        return sum(r["status"] == status and level in (None, r["level"]) for r in self.results)

    def finish(self, path):
        failed = self.count("fail", REQUIRED)
        print(f"\n{self.count('pass')} passed, {failed} failed, "
              f"{self.count('fail', OPTIONAL)} optional missing, {self.count('skip')} skipped")
        if path:
            with open(path, "w") as fh:
                json.dump({"api": self.api, "name": self.name or self.server, "server": self.server, "version": self.version,
                           "software": self.software,
                           "date": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                           "checks": self.results}, fh, indent=2)
                fh.write("\n")
        return 1 if failed else 0


def check_service_info(report, artifact, get):
    def run():
        answer = get()
        expect(answer.status == 200, f"HTTP {answer.status}")
        info = answer.json()
        kind = info.get("type") or {}
        report.version, report.software = kind.get("version"), info.get("version")
        expect(str(kind.get("artifact", "")).lower() == artifact, f"type.artifact is {kind.get('artifact')!r}")
        missing = [k for k in ("id", "name", "version", "organization") if not info.get(k)]
        expect(not missing, "no " + ", ".join(missing))
        return f"{info['name']} {info['version']}, {artifact.upper()} {kind.get('version')}"
    return run


# ---------------------------------------------------------------------------
# TES
# ---------------------------------------------------------------------------

class Tes:
    def __init__(self, args):
        base = args.server.rstrip("/")
        self.base = base if base.endswith("/v1") else base + "/v1"
        self.headers, self.image, self.timeout = auth_headers(args), args.image, args.timeout
        self.run_id = uuid.uuid4().hex[:12]
        self.storage = args.storage and f"{args.storage.rstrip('/')}/ga4gh-conformance-{self.run_id}"
        self.ids, self.done = {}, {}

    def call(self, method, path, body=None):
        return request(method, self.base + path, body, self.headers)

    def sh(self, script, **more):
        return {"image": self.image, "command": ["sh", "-c", script], **more}

    def submit(self, key, executors, **more):
        """Errors are kept for the check that asks for this task."""
        task = {"name": f"conformance-{self.run_id}-{key}", "executors": executors,
                "resources": {"cpu_cores": 1, "ram_gb": 0.5, "disk_gb": 1}, **more}
        try:
            answer = self.call("POST", "/tasks", task)
            expect(answer.status == 200, f"HTTP {answer.status} for a new task: {short(answer.body.decode(errors='replace'))}")
            self.ids[key] = answer.json().get("id") or Failed("the answer to a new task has no id")
        except Exception as e:  # noqa: BLE001
            self.ids[key] = e

    def id(self, key):
        if isinstance(self.ids[key], Exception):
            raise self.ids[key]
        return urllib.parse.quote(self.ids[key], safe="")

    def get(self, key, view="FULL"):
        answer = self.call("GET", f"/tasks/{self.id(key)}?view={view}")
        expect(answer.status == 200, f"HTTP {answer.status}")
        return answer.json()

    def wait(self, key, until=TERMINAL):
        if key in self.done:
            return self.done[key]
        # from now, as a server may run one task at a time
        end, task = time.time() + self.timeout, {}
        while time.time() < end:
            task = self.get(key)
            if task.get("state") in until | TERMINAL:
                if task["state"] in TERMINAL:
                    self.done[key] = task
                return task
            time.sleep(1)
        raise Failed(f"still {task.get('state')} after {self.timeout} s")

    def ends(self, key, state="COMPLETE", codes=(0,)):
        """Waits for a task, and compares its state and the exit codes of its last try."""
        task = self.wait(key)
        logs = task.get("logs") or [{}]
        executors = logs[-1].get("logs") or []
        # a 0 may be left out, as Protocol Buffers' JSON does, though the spec requires it
        seen = tuple(e.get("exit_code", 0) for e in executors)
        why = "; ".join(filter(None, [short(e.get("stderr") or "", 100) for e in executors]
                                      + [short(logs[-1].get("system_logs") or "", 200)]))
        expect(task["state"] == state and seen == tuple(codes),
               f"{task['state']} with exit codes {list(seen)}, not {state} with {list(codes)}" + (f": {why}" if why else ""))
        return task


def check_tes(args):
    tes, report = Tes(args), Report("tes", args)
    answer = None
    try:
        answer = tes.call("GET", "/service-info")
    except OSError as e:
        print(f"No answer from {tes.base}: {e}", file=sys.stderr)
        return 2
    report.check("service-info", "Says what it is (service-info)", check_service_info(report, "tes", lambda: answer))

    # All at once, as most of the time goes to waiting. Each does its check in the
    # container, and says how it went with its exit code: TES promises nothing
    # about what a task prints.
    sh, submit = tes.sh, tes.submit
    tags = {"suite": tes.run_id, "empty": "", "with space": "ä/ö"}
    submit("ok", [sh("echo to-stdout; echo to-stderr >&2")], tags=tags, description="hello")
    submit("exit-code", [sh("exit 42")])
    submit("content", [sh('[ "$(cat /conformance/in.txt)" = "$(printf \'line 1\\nline 2 ä\')" ]')],
           inputs=[{"path": "/conformance/in.txt", "content": "line 1\nline 2 ä\n", "type": "FILE"}])
    submit("large-content", [sh("[ $(wc -c < /conformance/large.txt) = 131072 ]")],
           inputs=[{"path": "/conformance/large.txt", "content": "x" * 131071 + "\n", "type": "FILE"}])
    submit("env", [sh("[ \"$GREETING\" = 'hello $world' ]", env={"GREETING": "hello $world"})])
    submit("workdir", [sh('[ "$(pwd)" = /tmp ]', workdir="/tmp")])
    submit("argv", [{"image": tes.image, "command": ["test", "a  b'\"$HOME", "=", "a  b'\"$HOME"]}])
    submit("stdio", [sh("tr a-z A-Z; echo problem >&2", stdin="/conformance/in.txt",
                        stdout="/shared/out.txt", stderr="/shared/err.txt"),
                     sh('[ "$(cat /shared/out.txt)" = HELLO ] && [ "$(cat /shared/err.txt)" = problem ]')],
           inputs=[{"path": "/conformance/in.txt", "content": "hello\n", "type": "FILE"}], volumes=["/shared"])
    submit("order", [sh("sleep 2; echo first > /shared/a"), sh('[ "$(cat /shared/a)" = first ]')], volumes=["/shared"])
    submit("stop", [sh("true"), sh("exit 3"), sh("true")])
    submit("ignore-error", [sh("exit 3", ignore_error=True), sh("true")])
    submit("cancel", [sh("sleep 600")])
    if tes.storage:
        submit("write", [sh("mkdir -p /out/sub && echo one > /out/one.txt && echo a > /out/sub/a.txt"
                            " && echo b > /out/sub/b.txt && echo c > /out/sub/c.log")],
               outputs=[{"path": "/out/one.txt", "url": f"{tes.storage}/one.txt", "type": "FILE"},
                        {"path": "/out/sub", "url": f"{tes.storage}/dir", "type": "DIRECTORY"}], volumes=["/out"])
        submit("wildcard", [sh("mkdir -p /out/sub && echo a > /out/sub/a.txt && echo b > /out/sub/b.txt && echo c > /out/sub/c.log")],
               outputs=[{"path": "/out/sub/*.txt", "path_prefix": "/out", "url": f"{tes.storage}/glob", "type": "FILE"}], volumes=["/out"])

    check = report.check

    def views():
        tes.wait("large-content")
        minimal = tes.get("large-content", "MINIMAL")
        extra = {k for k, v in minimal.items() if v} - {"id", "state"}
        expect({"id", "state"} <= set(minimal) and not extra, f"MINIMAL has {sorted(minimal)}")
        basic = tes.get("large-content", "BASIC")
        expect(basic.get("executors"), "BASIC has no executors")
        expect(not any(i.get("content") for i in basic.get("inputs") or []), "BASIC has the content of an input")
        full = tes.get("large-content", "FULL")
        expect(any(i.get("content") for i in full.get("inputs") or []), "FULL has no content of an input")

    def times():
        log = (tes.ends("ok").get("logs") or [{}])[-1]
        seen = [log.get("start_time"), log.get("end_time")] + [t for e in log.get("logs") or [] for t in (e.get("start_time"), e.get("end_time"))]
        bad = [t for t in seen if not RFC3339.match(t or "")]
        expect(not bad, f"times that are missing or not RFC 3339: {bad}")

    def echo():
        task = tes.ends("ok")
        expect(task.get("tags") == tags, f"tags are {task.get('tags')}, not {tags}")
        expect(task.get("description") == "hello" and task.get("name", "").endswith("-ok"), "the name or description isn't the one sent")

    def logged():
        log = ((tes.ends("ok").get("logs") or [{}])[-1].get("logs") or [{}])[0]
        expect("to-stdout" in (log.get("stdout") or "") and "to-stderr" in (log.get("stderr") or ""),
               f"stdout is {short(log.get('stdout'))}, stderr is {short(log.get('stderr'))}")

    def stops():
        task = tes.wait("stop")
        codes = [e.get("exit_code", 0) for e in ((task.get("logs") or [{}])[-1].get("logs") or [])]
        # an executor that didn't run may have an empty log, but no start time
        ran = [e for e in ((task.get("logs") or [{}])[-1].get("logs") or []) if e.get("start_time") or e.get("exit_code")]
        expect(task["state"] == "EXECUTOR_ERROR", f"{task['state']} with exit codes {codes}")
        expect(len(ran) <= 2, "the third command ran, after the second had failed")

    def listed(query, keys):
        names, token = set(), ""
        for _ in range(20):
            answer = tes.call("GET", f"/tasks?view=BASIC&{query}" + (f"&page_token={urllib.parse.quote(token)}" if token else ""))
            expect(answer.status == 200, f"HTTP {answer.status}")
            page = answer.json()
            expect(isinstance(page.get("tasks"), list), "the answer has no list of tasks")
            names |= {t.get("name", "") for t in page["tasks"]}
            token = page.get("next_page_token")
            if not token:
                break
        want = {f"conformance-{tes.run_id}-{k}" for k in keys}
        expect(names == want, f"{len(names - want)} other tasks listed, {len(want - names)} missing")

    def lists():
        tes.id("ok")
        answer = tes.call("GET", "/tasks?page_size=5")
        expect(answer.status == 200, f"HTTP {answer.status}")
        tasks = answer.json().get("tasks")
        expect(isinstance(tasks, list) and tasks, "the answer has no list of tasks")
        expect(len(tasks) <= 5, f"{len(tasks)} tasks for a page_size of 5")
        expect(all(t.get("id") and t.get("state") for t in tasks), "a task without id or state")

    def cancels():
        tes.wait("cancel", {"RUNNING"})
        answer = tes.call("POST", f"/tasks/{tes.id('cancel')}:cancel")
        expect(answer.status == 200, f"HTTP {answer.status}")
        tes.done.pop("cancel", None)
        end = time.time() + tes.timeout
        while tes.get("cancel", "MINIMAL").get("state") == "CANCELING" and time.time() < end:
            time.sleep(1)
        state = tes.wait("cancel").get("state")
        expect(state == "CANCELED", f"{state} after it was canceled")

    def unknown():
        answer = tes.call("GET", f"/tasks/no-such-task-{tes.run_id}")
        expect(answer.status == 404, f"HTTP {answer.status}")

    def invalid():
        answer = tes.call("POST", "/tasks", {"name": f"conformance-{tes.run_id}-invalid"})
        if answer.status == 200:
            tes.ids["invalid"] = answer.json().get("id")
            tes.call("POST", f"/tasks/{tes.id('invalid')}:cancel")
        expect(400 <= answer.status < 500, f"HTTP {answer.status}")

    def reads_back(kind):
        if not tes.storage:
            raise Skipped("needs --storage")
        tests = {
            "file": ("write", [{"path": "/in/one.txt", "url": f"{tes.storage}/one.txt", "type": "FILE"}], '[ "$(cat /in/one.txt)" = one ]'),
            "directory": ("write", [{"path": "/in/dir", "url": f"{tes.storage}/dir", "type": "DIRECTORY"}],
                          '[ "$(cat /in/dir/a.txt /in/dir/b.txt /in/dir/c.log | tr -d \'\\n\')" = abc ]'),
            "wildcard": ("wildcard", [{"path": "/in/glob", "url": f"{tes.storage}/glob", "type": "DIRECTORY"}],
                         '[ "$(cat /in/glob/sub/a.txt /in/glob/sub/b.txt | tr -d \'\\n\')" = ab ] && [ ! -e /in/glob/sub/c.log ]'),
        }
        writer, inputs, script = tests[kind]
        tes.ends(writer)
        tes.submit(f"read-{kind}", [sh(script)], inputs=inputs)
        tes.ends(f"read-{kind}")

    check("run", "Runs a command to COMPLETE", lambda: tes.ends("ok") and None)
    check("exit-code", "Reports the exit code of a failed command (42)", lambda: tes.ends("exit-code", "EXECUTOR_ERROR", [42]) and None)
    check("argv", "Passes a command's arguments on unchanged", lambda: tes.ends("argv") and None)
    check("env", "Sets environment variables", lambda: tes.ends("env") and None)
    check("workdir", "Runs in the workdir", lambda: tes.ends("workdir") and None)
    check("content", "Writes an input file from its content", lambda: tes.ends("content") and None)
    check("large-content", "Takes 128 KiB of content", lambda: tes.ends("large-content") and None)
    check("stdio", "Redirects stdin, stdout and stderr to files", lambda: tes.ends("stdio", codes=[0, 0]) and None)
    check("order", "Runs executors in order, with shared volumes", lambda: tes.ends("order", codes=[0, 0]) and None)
    check("stop", "Stops at the first executor that fails", stops)
    check("ignore-error", "Goes on after a failure with ignore_error", lambda: tes.ends("ignore-error", codes=[3, 0]) and None)
    check("output-file", "Stores an output file, and stages it as an input", lambda: reads_back("file"))
    check("output-directory", "Stores and stages a directory", lambda: reads_back("directory"))
    check("output-wildcard", "Stores outputs by wildcard, below path_prefix", lambda: reads_back("wildcard"))
    check("cancel", "Cancels a running task", cancels)
    check("echo", "Gives back the name, description and tags", echo)
    check("times", "Gives start and end times in RFC 3339", times)
    check("views", "Has the MINIMAL, BASIC and FULL views", views)
    check("list", "Lists tasks, in pages", lists)
    every = [k for k, v in tes.ids.items() if not isinstance(v, Exception) and k != "invalid"]
    check("filter-name", "Lists tasks by the start of their name", lambda: listed(f"name_prefix=conformance-{tes.run_id}-", every), OPTIONAL)
    check("filter-tag", "Lists tasks by tag", lambda: listed(f"tag_key=suite&tag_value={tes.run_id}", ["ok"]), OPTIONAL)
    check("logs", "Has what a command printed in its log", logged, OPTIONAL)
    check("unknown", "Answers 404 for a task that doesn't exist", unknown, OPTIONAL)
    check("invalid", "Refuses a task without executors", invalid, OPTIONAL)
    return report.finish(args.json)


# ---------------------------------------------------------------------------
# DRS
# ---------------------------------------------------------------------------

HASHES = {"md5": "md5", "sha1": "sha1", "sha-1": "sha1", "sha256": "sha256", "sha-256": "sha256", "sha512": "sha512", "sha-512": "sha512"}


def check_drs(args):
    report = Report("drs", args)
    base, headers = args.server.rstrip("/"), auth_headers(args)
    if not base.endswith("/ga4gh/drs/v1"):
        base += "/ga4gh/drs/v1"
    passport = None
    if args.passport:
        with open(args.passport) as fh:
            passport = fh.read().strip()

    def object_url(id, *more):
        return "/".join([base, "objects", urllib.parse.quote(id, safe=""), *more])

    def read(url, with_passport=False):
        if with_passport:
            return request("POST", url, {"passports": [passport]}, headers)
        return request("GET", url, headers=headers)

    try:
        answer = request("GET", base + "/service-info", headers=headers)
    except OSError as e:
        print(f"No answer from {base}: {e}", file=sys.stderr)
        return 2
    report.check("service-info", "Says what it is (service-info)", check_service_info(report, "drs", lambda: answer))

    found = {}

    def described(id, key, with_passport=False, bundle=False):
        def run():
            if not id:
                raise Skipped("needs " + {"object": "--object", "bundle": "--bundle", "controlled": "--controlled and --passport"}[key])
            answer = read(object_url(id), with_passport)
            expect(answer.status == 200, f"HTTP {answer.status}: {short(answer.body.decode(errors='replace'))}")
            obj = found[key] = answer.json()
            missing = [k for k in ("id", "self_uri", "size", "created_time", "checksums") if obj.get(k) in (None, "", [])]
            expect(not missing, "no " + ", ".join(missing))
            expect(str(obj["self_uri"]).startswith("drs://"), f"self_uri is {obj['self_uri']}")
            expect(isinstance(obj["size"], int), f"size is {obj['size']!r}, not a number")
            expect(RFC3339.match(obj["created_time"]), f"created_time is {obj['created_time']}, not RFC 3339")
            expect(all(c.get("type") and c.get("checksum") for c in obj["checksums"]), f"checksums are {short(obj['checksums'])}")
            if bundle:
                expect(obj.get("contents"), "a bundle without contents")
                expect(all(c.get("name") for c in obj["contents"]), "contents without a name")
            else:
                expect(obj.get("access_methods"), "no access_methods")
        return run

    def location(key, with_passport=False):
        """The first URL to read an object by HTTP, with the headers it needs."""
        if key not in found:
            raise Skipped("the object couldn't be read")
        seen = []
        for method in found[key].get("access_methods") or []:
            url = method.get("access_url")
            # an s3:// URL can come with an access_id, which gives a signed one
            direct = isinstance(url, dict) and str(url.get("url")).startswith(("http://", "https://"))
            if not direct and method.get("access_id"):
                answer = read(object_url(args.controlled if with_passport else args.object, "access",
                                         urllib.parse.quote(method["access_id"], safe="")), with_passport)
                if answer.status == 202:
                    raise Skipped("the server is still getting it ready (HTTP 202)")
                expect(answer.status == 200, f"HTTP {answer.status} for the access_id {method['access_id']}: {short(answer.body.decode(errors='replace'))}")
                url = answer.json()
            expect(url, f"an access method ({method.get('type')}) with neither access_url nor access_id")
            expect(isinstance(url, dict) and url.get("url"), f"access_url is {short(url)}, not an object with a url")
            if url["url"].startswith(("http://", "https://")):
                # `Name: value`, as DRS has them
                extra = dict(h.split(":", 1) for h in url.get("headers") or [] if ":" in h)
                return url["url"], {k.strip(): v.strip() for k, v in extra.items()}
            seen.append(url["url"].split(":", 1)[0])
        raise Skipped(f"only has {', '.join(seen)} URLs")

    def bytes_match(key, with_passport=False):
        def run():
            url, extra = location(key, with_passport)
            obj = found[key]
            if obj.get("size", 0) > args.max_size:
                raise Skipped(f"{obj['size']} bytes is over --max-size")
            answer = request("GET", url, headers=extra)
            expect(answer.status == 200, f"HTTP {answer.status} from {urllib.parse.urlsplit(url).netloc}")
            expect(len(answer.body) == obj.get("size"), f"{len(answer.body)} bytes, but its size is {obj.get('size')}")
            known = [c for c in obj.get("checksums") or [] if str(c.get("type")).lower() in HASHES]
            expect(known, f"no checksum of a known type: {short(obj.get('checksums'))}")
            for c in known:
                seen = hashlib.new(HASHES[c["type"].lower()], answer.body).hexdigest()
                expect(seen == c["checksum"].lower(), f"{c['type']} is {seen}, not {c['checksum']}")
            return f"{len(answer.body)} bytes, {', '.join(c['type'] for c in known)}"
        return run

    def ranges():
        url, extra = location("object")
        size = found["object"].get("size", 0)
        if size < 2:
            raise Skipped("the object is too small")
        answer = request("GET", url, headers={**extra, "Range": "bytes=1-1"}, limit=2)
        expect(answer.status == 206 and len(answer.body) == 1, f"HTTP {answer.status} for a range")

    def self_uri():
        if "object" not in found:
            raise Skipped("the object couldn't be read")
        uri = found["object"]["self_uri"]
        host, _, id = uri[len("drs://"):].partition("/")
        expect(host and id, f"{uri} has no host or ID: a compact identifier?")
        expect(host == urllib.parse.urlsplit(base).netloc, f"{uri} is for another host")
        answer = read(object_url(urllib.parse.unquote(id)))
        expect(answer.status == 200, f"HTTP {answer.status} for {uri}")

    def unknown():
        answer = read(object_url(f"no-such-object-{uuid.uuid4()}"))
        expect(answer.status == 404, f"HTTP {answer.status}")

    def needs_passport(run):
        def checked():
            if not (args.controlled and passport):
                raise Skipped("needs --controlled and --passport")
            return run()
        return checked

    def refused(answer):
        """Refused when it is described, or else when its bytes are asked for."""
        if answer.status == 200:
            for method in answer.json().get("access_methods") or []:
                expect(not method.get("access_url"), "gives an access_url")
                if method.get("access_id"):
                    answer = read(object_url(args.controlled, "access", urllib.parse.quote(method["access_id"], safe="")))
                    break
            else:
                raise Failed("described, with no way to read it")
        expect(answer.status in (401, 403), f"HTTP {answer.status}")
        return f"HTTP {answer.status}"

    def forged():
        parts = passport.split(".")
        expect(len(parts) == 3, "the Passport isn't a JSON Web Token")
        bad = ".".join(parts[:2] + [parts[2][::-1]])
        return refused(request("POST", object_url(args.controlled), {"passports": [bad]}, headers))

    def authorizations():
        answer = request("OPTIONS", object_url(args.controlled), headers=headers)
        expect(answer.status == 200, f"HTTP {answer.status}")
        types = answer.json().get("supported_types") or []
        expect("PassportAuth" in types, f"supported_types is {types}")

    check = report.check
    check("object", "Describes an object", described(args.object, "object"))
    check("bytes", "Its bytes match its size and checksums", bytes_match("object"))
    check("bundle", "Describes a bundle, with its contents", described(args.bundle, "bundle", bundle=True))
    check("unknown", "Answers 404 for an object that doesn't exist", unknown)
    check("self-uri", "Its self_uri leads back to it", self_uri, OPTIONAL)
    check("range", "Reads part of a file", ranges, OPTIONAL)
    check("passport-none", "Refuses a controlled object without a Passport",
          needs_passport(lambda: refused(read(object_url(args.controlled)))))
    check("passport-forged", "Refuses a Passport with a false signature", needs_passport(forged))
    check("passport", "Describes it with a Passport", needs_passport(described(args.controlled, "controlled", with_passport=True)))
    check("passport-bytes", "Its bytes match, read with a Passport", needs_passport(bytes_match("controlled", with_passport=True)))
    check("authorizations", "Says that it takes Passports (OPTIONS)", needs_passport(authorizations), OPTIONAL)
    return report.finish(args.json)


def main():
    parser = argparse.ArgumentParser(description="Check what a GA4GH TES or DRS server does.",
                                     epilog="Set GA4GH_TOKEN for a bearer token, or --user and GA4GH_PASSWORD.")
    apis = parser.add_subparsers(dest="api", required=True)
    tes = apis.add_parser("tes", help="check a TES server, by running small tasks")
    tes.add_argument("server", help="its URL, without /v1, e.g. http://localhost:8000")
    tes.add_argument("--image", default="alpine:3.22", help="image with a shell to run tasks in (default: %(default)s)")
    tes.add_argument("--storage", help="where tasks may store files, e.g. s3://my-bucket or file:///tmp/tes")
    tes.add_argument("--timeout", type=int, default=300, help="seconds to wait for one task (default: %(default)s)")
    tes.set_defaults(run=check_tes)
    drs = apis.add_parser("drs", help="check a DRS server, by reading objects")
    drs.add_argument("server", help="its URL, e.g. https://drs.example.org")
    drs.add_argument("--object", help="ID of an object it has")
    drs.add_argument("--bundle", help="ID of a bundle it has")
    drs.add_argument("--controlled", help="ID of an object that needs a Passport")
    drs.add_argument("--passport", metavar="FILE", help="file with a Passport for that object")
    drs.add_argument("--max-size", type=int, default=100_000_000, help="don't read objects over this many bytes (default: %(default)s)")
    drs.set_defaults(run=check_drs)
    for p in (tes, drs):
        p.add_argument("--user", help="user name for HTTP Basic authentication")
        p.add_argument("--name", help="what to call the server in the results")
        p.add_argument("--json", metavar="FILE", help="also write the results to this file")
    args = parser.parse_args()
    sys.exit(args.run(args))


if __name__ == "__main__":
    main()
