#!/usr/bin/env python3
"""
Tests the checker itself: it passes servers that do as the specs say, and for each
thing a server can do wrong, fails the check for it and no other.

Run with: python3 -m unittest discover conformance
"""

import contextlib
import hashlib
import io
import json
import os
import re
import sys
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest import mock
from urllib.parse import parse_qs, unquote, urlsplit

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import ga4gh_conformance as checker  # noqa: E402

NOW = "2027-01-02T03:04:05Z"
BYTES = b"chr1\t100\n"


def info(artifact, version):
    return {"id": "x", "name": "Fake", "version": "1", "organization": {"name": "x"},
            "type": {"group": "org.ga4gh", "artifact": artifact, "version": version}}


class Fake(BaseHTTPRequestHandler):
    """A server with one `fault`, or none."""
    protocol_version = "HTTP/1.1"

    def log_message(self, *_):
        pass

    def answer(self, status, body, headers=()):
        data = body if isinstance(body, bytes) else json.dumps(body).encode()
        self.send_response(status)
        for name, value in headers:
            self.send_header(name, value)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        return json.loads(self.rfile.read(int(self.headers.get("Content-Length") or 0)) or "{}")


class FakeTes(Fake):
    """Runs nothing: it knows how each of the checker's tasks should end."""

    CODES = {"exit-code": [42], "stop": [0, 3], "ignore-error": [3, 0], "stdio": [0, 0], "order": [0, 0]}

    def task(self, id, view):
        task = json.loads(json.dumps(self.server.tasks[id]))
        fault, key = self.server.fault, re.sub(r"^conformance-[0-9a-f]+-", "", task["name"])
        codes = list(self.CODES.get(key, [0]))
        state = "EXECUTOR_ERROR" if key in ("exit-code", "stop") else "COMPLETE"
        if key == "cancel":
            codes, state = [], self.server.canceled.get(id, "RUNNING")
        if fault == key:  # the command itself didn't do what it should
            codes, state = [1], "EXECUTOR_ERROR"
        if fault == "stop" and key == "stop":
            codes = [0, 3, 0]
        time = "yesterday" if fault == "times" else NOW
        log = {"start_time": time, "end_time": time}
        task.update(id=id, state=state, logs=[{**log, "logs": [
            {**log, "exit_code": c, "stdout": "to-stdout", "stderr": "" if fault == "logs" else "to-stderr"} for c in codes]}])
        if fault == "echo":
            task.pop("tags", None)
        if view == "MINIMAL" and fault != "views":
            return {"id": id, "state": state}
        if view == "BASIC":
            for i in task.get("inputs", []):
                i.pop("content", None)
        return task

    def do_GET(self):
        url, fault = urlsplit(self.path), self.server.fault
        query = {k: v[0] for k, v in parse_qs(url.query, keep_blank_values=True).items()}
        if url.path == "/v1/service-info":
            return self.answer(200, info("wes" if fault == "service-info" else "tes", "1.1.0"))
        if url.path == "/v1/tasks":
            tasks = [self.task(i, query.get("view", "MINIMAL")) for i, t in self.server.tasks.items()
                     if (fault == "filter-name" or t["name"].startswith(query.get("name_prefix", "")))
                     and (fault == "filter-tag" or "tag_key" not in query
                          or t.get("tags", {}).get(query["tag_key"]) == query["tag_value"])]
            size = 256 if fault == "list" else int(query.get("page_size", 7))
            start = int(query.get("page_token", 0))
            page = {"tasks": tasks[start:start + size]}
            if start + size < len(tasks):
                page["next_page_token"] = str(start + size)
            return self.answer(200, page)
        id = unquote(url.path[len("/v1/tasks/"):])
        if id not in self.server.tasks:
            return self.answer(500 if fault == "unknown" else 404, {})
        self.answer(200, self.task(id, query.get("view", "MINIMAL")))

    def do_POST(self):
        body, path = self.body(), unquote(self.path)
        if path.endswith(":cancel"):
            id = path[len("/v1/tasks/"):-len(":cancel")]
            self.server.canceled[id] = "COMPLETE" if self.server.fault == "cancel" else "CANCELED"
            return self.answer(200, {})
        if not body.get("executors") and self.server.fault != "invalid":
            return self.answer(400, {"msg": "no executors"})
        id = f"task/{len(self.server.tasks)}"
        self.server.tasks[id] = body
        self.answer(200, {"id": id})


class FakeDrs(Fake):
    """Has a file `a/b`, a bundle `all`, and `secret`, which takes the Passport h.p.sig"""

    def do_GET(self):
        self.reply(None)

    def do_POST(self):
        self.reply((self.body().get("passports") or [None])[0])

    def do_OPTIONS(self):
        types = ["None"] if self.server.fault == "authorizations" else ["PassportAuth"]
        self.answer(200, {"supported_types": types})

    def reply(self, passport):
        fault, host = self.server.fault, self.headers["Host"]
        path = self.path[len("/ga4gh/drs/v1"):]
        if self.path.startswith("/bytes"):
            if self.path == "/bytes/signed-only" and self.headers.get("X-Key") != "k:1":
                return self.answer(403, b"")
            if self.headers.get("Range") and fault != "range":
                return self.answer(206, BYTES[1:2])
            return self.answer(200, BYTES[::-1] if fault == "bytes" else BYTES)
        if path == "/service-info":
            return self.answer(200, info("tes" if fault == "service-info" else "drs", "1.4.0"))
        id, *access = [unquote(p) for p in path[len("/objects/"):].split("/")]
        if id == "secret" and passport != "h.p.sig":
            forged = passport is not None
            if not (fault == "passport-none" and not forged or fault == "passport-forged" and forged):
                return self.answer(403 if forged else 401, {"msg": "no"})
        if id not in ("a/b", "all", "secret"):
            return self.answer(200 if fault == "unknown" else 404, {})
        if access:
            return self.answer(200, {"url": f"http://{host}/bytes/signed-only", "headers": ["X-Key: k:1"]})
        obj = {"id": id, "size": len(BYTES), "created_time": NOW,
               "self_uri": f"drs://{'elsewhere.org' if fault == 'self-uri' else host}/{id.replace('/', '%2F')}",
               "checksums": [{"type": "sha-256", "checksum": hashlib.sha256(BYTES).hexdigest()}]}
        if id == "all":
            obj["contents"] = [] if fault == "bundle" else [{"name": "b", "id": "a/b"}]
        else:
            obj["access_methods"] = [{"type": "s3", "access_id": "s3", "access_url": {"url": "s3://bucket/key"}}]
        if fault == "object" and id == "a/b":
            obj["created_time"] = None
        self.answer(200, obj)


def run(handler, api, fault, *args):
    """The checker's exit status, and its results by check."""
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    server.fault, server.canceled = fault, {}
    server.tasks = {"other": {"name": "someone else's", "executors": [{"image": "x", "command": ["x"]}]}}
    threading.Thread(target=server.serve_forever, args=(0.02,), daemon=True).start()
    try:
        with tempfile.TemporaryDirectory() as tmp, contextlib.redirect_stdout(io.StringIO()):
            out, passport = os.path.join(tmp, "out.json"), os.path.join(tmp, "passport")
            with open(passport, "w") as fh:
                fh.write("h.p.sig\n")
            argv = ["x", api, f"http://127.0.0.1:{server.server_port}", "--json", out, *args]
            if api == "tes":
                argv += ["--timeout", "5"]
            if api == "drs":
                argv += ["--object", "a/b", "--bundle", "all", "--controlled", "secret", "--passport", passport]
            with mock.patch.object(sys, "argv", argv):
                try:
                    checker.main()
                except SystemExit as e:
                    with open(out) as fh:
                        return e.code, {c["id"]: c for c in json.load(fh)["checks"]}
    finally:
        server.shutdown()
        server.server_close()


class Checks(unittest.TestCase):

    def only(self, handler, api, fault, *args):
        code, checks = run(handler, api, fault, *args)
        bad = {id: c["detail"] for id, c in checks.items() if c["status"] == "fail"}
        self.assertEqual({fault} if fault else set(), set(bad), bad)
        self.assertEqual(int(bool(fault) and checks[fault]["level"] == "required"), code)
        return checks

    def test_tes(self):
        ids = self.only(FakeTes, "tes", None, "--storage", "s3://bucket")
        self.assertFalse([id for id, c in ids.items() if c["status"] == "skip"])
        # a fault in a task that several checks look at shows in each of them
        shared = {"run", "output-file", "output-directory", "output-wildcard"}
        for fault in set(ids) - shared:
            with self.subTest(fault=fault):
                self.only(FakeTes, "tes", fault, "--storage", "s3://bucket")
        for fault, check in {"read-file": "output-file", "read-directory": "output-directory", "read-wildcard": "output-wildcard"}.items():
            with self.subTest(fault=fault):
                _, checks = run(FakeTes, "tes", fault, "--storage", "s3://bucket")
                self.assertEqual([check], [id for id, c in checks.items() if c["status"] == "fail"])

    def test_drs(self):
        ids = self.only(FakeDrs, "drs", None)
        self.assertFalse([id for id, c in ids.items() if c["status"] == "skip"])
        for fault in set(ids) - {"bytes", "passport", "passport-bytes"}:
            with self.subTest(fault=fault):
                self.only(FakeDrs, "drs", fault)
        _, checks = run(FakeDrs, "drs", "bytes")
        self.assertEqual({"bytes", "passport-bytes"}, {id for id, c in checks.items() if c["status"] == "fail"})

    def test_no_server(self):
        with mock.patch.object(sys, "argv", ["x", "tes", "http://127.0.0.1:9"]), \
                contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as e:
            checker.main()
        self.assertEqual(2, e.exception.code)


if __name__ == "__main__":
    unittest.main()
