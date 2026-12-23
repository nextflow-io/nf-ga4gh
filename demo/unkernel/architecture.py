# Draws the diagram of drs.nf going through the two GA4GH APIs:
#   python3 architecture.py
# writes architecture.svg, for README.md, and web/diagram.json, from which
# web/diagram.js draws the same diagram in the page, where selecting a part
# expands it and condenses the others. For that, every part is laid out once
# per view, in a wide and a narrow (phone) version; the page moves the parts
# from one view's numbers to the next's.
import json
from html import escape
from pathlib import Path

VIEWS = ["overview", "nextflow", "drs", "tes", "task"]

def txt(x, y, s, cls, anchor=None):
    a = f' text-anchor="{anchor}"' if anchor else ""
    return f'<text class="{cls}" x="{x:g}" y="{y:g}"{a} xml:space="preserve">{escape(s, quote=False)}</text>'

def lines(items, cls, step):
    return "".join(txt(0, i * step, s, cls) for i, s in enumerate(items))

class Figure:
    """The parts, and where each is in each view: rects as x, y, w, h; groups
    as x, y; wires as x1, y1, x2, y2; and an opacity last."""
    def __init__(self, narrow):
        self.narrow, self.items, self.static, self.dots, self.areas = narrow, {}, [], {}, {}
        self.boxes = {}  # (view, box) -> its corner, for what a view leaves out
        self.W, self.H = (400, 616) if narrow else (800, 620)
        self.frame()
        for v in VIEWS:
            self.view = v
            self.layout(v)
        self.fill()

    # ---- what a view is made of
    def put(self, key, kind, nums, on=1, **more):
        it = self.items.setdefault(key, {"k": key, "kind": kind, "v": {}, **more})
        it["v"][self.view] = [round(n, 1) for n in nums] + [on]

    def rect(self, key, cls, x, y, w, h, rx=12, on=1, shadow=False):
        self.boxes[self.view, key] = (x, y)
        self.put(key, "rect", (x, y, w, h), on, cls=cls, rx=rx, shadow=shadow)

    def group(self, box, x, y, svg, name=""):
        # x, y from the corner of a box; what is in a group never changes, so
        # the same text in two views is one part that moves
        bx, by = self.boxes[self.view, box]
        self.put(f"{box}|{name}|{svg}", "g", (bx + x, by + y), svg=svg, box=box, d=(x, y))

    def wire(self, key, x1, y1, x2, y2, both=False, cls="wire", on=1):
        self.put(key, "wire", (x1, y1, x2, y2), on, cls=cls, both=both)

    def fill(self):
        # a part that a view leaves out waits there, unseen, where its box is
        def corner(v, box):
            if (v, box) in self.boxes:
                return self.boxes[v, box]
            u = next(u for u in VIEWS if (u, box) in self.boxes)  # a screen: it stays put in its card
            card = box.split("-")[0]
            return [self.boxes[v, card][i] + self.boxes[u, box][i] - self.boxes[u, card][i] for i in (0, 1)]
        for it in self.items.values():
            for v in VIEWS:
                if v in it["v"]:
                    continue
                near = next(it["v"][u] for u in VIEWS if u in it["v"])
                x, y = corner(v, it["box"] if it["kind"] == "g" else it["k"])
                dx, dy = it.get("d", (0, 0))
                it["v"][v] = [round(x + dx, 1), round(y + dy, 1), *near[2:-1], 0]
        # the wires, then the boxes, what is in them, and the numbered steps.
        # What moves along a wire goes over it and under the boxes. The page
        # lights each step's parts: they carry its number, or their box's name
        for it in self.items.values():
            key = it["box"] if it["kind"] == "g" else it["k"]
            it["step"] = int(key[1]) if key[1:].isdigit() else 0
            it["in"] = "" if it["step"] or it["kind"] == "wire" else key.removesuffix("-screen")
        rank = lambda it: 0 if it["kind"] == "wire" else 1 if it["kind"] == "rect" else 3 if it["step"] else 2
        order = sorted(self.items.values(), key=rank)
        for it in order:
            it.pop("box", None), it.pop("d", None)
        self.items = {it["k"]: it for it in order}

    # ---- the frame: the browser tab, and the machine in it
    def frame(self):
        add = self.static.append
        if self.narrow:
            add('<rect class="card" x="4" y="4" width="392" height="608" rx="16" filter="url(#shadow)"/>')
            add(txt(24, 30, "YOUR BROWSER TAB", "tag muted"))
            add('<rect class="module" x="12" y="44" width="376" height="516" rx="14"/>')
            add(txt(24, 70, "unkernel.wasm", "name mono"))
            add(txt(24, 88, "Alpine Linux on an emulated aarch64 CPU", "sub"))
            add(txt(200, 580, "Restored from a snapshot of about 51 MiB, with all of", "small", "middle"))
            add(txt(200, 596, "this already running. Nothing leaves the tab.", "small", "middle"))
            return
        add('<rect class="card" x="16" y="16" width="768" height="588" rx="18" filter="url(#shadow)"/>')
        add(txt(40, 47, "YOUR BROWSER TAB", "tag muted"))
        x = 760
        for s in ["DRS objects", "TES tasks", "Terminal"]:
            w = len(s) * 6.5 + 24
            x -= w
            add(f'<rect class="pill" x="{x:g}" y="32" width="{w:g}" height="22" rx="11"/>' + txt(x + w / 2, 47, s, "small", "middle"))
            x -= 8
        add('<rect class="module" x="40" y="68" width="720" height="488" rx="16"/>')
        add(txt(64, 100, "unkernel.wasm", "name mono"))
        add(txt(736, 100, "Alpine Linux on an emulated aarch64 CPU", "sub", "end"))
        add(txt(400, 584, "Restored from a snapshot of about 51 MiB, with all of this already running. Nothing leaves the tab.", "small", "middle"))

    # ---- one view
    def layout(self, v):
        n = self.narrow
        # Nextflow's width, the gap to the servers, and the heights of the
        # rows: the DRS server, the TES server, the task
        L, G, h1, h2, h3 = ({
            "overview": (124, 52, 150, 118, 122), "nextflow": (240, 44, 180, 158, 52), "drs": (84, 40, 286, 52, 52),
            "tes": (84, 40, 78, 260, 52), "task": (84, 40, 78, 52, 260),
        } if n else {
            "overview": (216, 240, 172, 96, 86), "nextflow": (440, 96, 206, 96, 52), "drs": (136, 96, 250, 52, 52),
            "tes": (136, 96, 84, 218, 52), "task": (216, 240, 84, 60, 210),
        })[v]
        X0, X1, Y1 = (24, 376, 104) if n else (64, 736, 120)
        RX, RW = X0 + L + G, X1 - X0 - L - G
        Y2 = Y1 + h1 + (10 if n else 12)
        Y3 = Y2 + h2 + (40 if n else 46)
        pad, inset = (10, 6) if n else (18, 12)
        title = "name" if n else "title"

        # Nextflow, with the plugin's two clients
        tall = h1 >= 150
        self.rect("nextflow", "card", X0, Y1, L, h1 + (Y2 - Y1 - h1) + h2, shadow=True)
        tag = tall and L >= 110
        if tag:
            self.group("nextflow", pad, 27, txt(0, 0, "WORKFLOW", "tag amber"))
        self.group("nextflow", pad, 46 if tag and n else 50 if tag else 27, txt(0, 0, "Nextflow", title))
        if L >= 200:
            self.group("nextflow", L - pad, (46 if n else 50) if tag else 27, txt(0, 0, "run drs.nf", "small mono", "end"))
        big = v == "nextflow"
        py = Y1 + ((56 if n else 66) if tall else 36)
        ph = ((90 if big else 54) if n else (112 if big else 78)) if tall else h1 - 40
        for key, y, h, color in [("drs-client", py, ph, "green"), ("tes-client", Y2, h2 - inset, "blue")]:
            api = key[:3].upper()
            self.rect(key, f"part {color}", X0 + inset, y, L - 2 * inset, h, 9)
            w, p = L - 2 * inset, 8 if n else 14
            mid = h < 50
            self.group(key, p, h / 2 + 5 if mid else 24 if n else 26, txt(0, 0, f"{api} client" if L >= 110 else api, "name"))
            if w >= 180 and not mid:
                self.group(key, w - p, 24 if n else 26, txt(0, 0, "nf-ga4gh", "small mono", "end"))
            elif w >= 100 and h >= 50:
                self.group(key, p, 42 if n else 48, txt(0, 0, "in nf-ga4gh", "small"))
            if big:
                code = {
                    ("DRS", False): ["file('drs://localhost:5000/inputs/sequences.fa')"],
                    ("DRS", True): ["drs://localhost:5000/", "  inputs/sequences.fa"],
                    ("TES", False): ["process.executor = 'tes'", "tes.endpoint = 'http://localhost:8000'"],
                    ("TES", True): ["process.executor = 'tes'", "tes.endpoint =", "  'http://localhost:8000'"],
                }[api, n]
                self.group(key, p, 45 if n else 49, lines(code, "code mono", 15 if n else 17))
                if api == "DRS":
                    self.group(key, p, 80 if n else 73, lines(["becomes a file for the task"] if n else
                        ["asks the server for the object, then for the URL of its file,", "which Nextflow stages for the task"], "small" if n else "sub", 18))
                elif n:
                    self.group(key, p, 96, lines(["a TES task for each task of", "the workflow"], "small", 16))
            elif w >= 180 and h >= 70:
                self.group(key, p, 48, lines({"DRS": ["turns drs:// inputs", "into files"], "TES": ["turns each process", "into a TES task"]}[api], "sub", 18))

        # the servers
        def server(key, y, h, label, name, port, color):
            self.rect(key, "card", RX, y, RW, h, shadow=True)
            tag = h >= 90 and RW >= 150
            if tag:
                self.group(key, pad, 27, txt(0, 0, label, f"tag {color}"))
            ty = (46 if n else 50) if tag else 30 if h >= 90 else h / 2 + 6
            self.group(key, pad if RW > 80 else 7, ty, txt(0, 0, name, title))
            if RW >= 130:
                self.group(key, RW - pad, ty, txt(0, 0, port, "small mono", "end"))
        server("drs", Y1, h1, "GA4GH DRS SERVER", "drs-lite", ":5000", "green")
        server("tes", Y2, h2, "GA4GH TES SERVER", "Funnel", ":8000", "blue")

        # the task, and the directory it shares with Nextflow
        stack = n and v == "task"  # on phones, one above the other
        if stack:
            t, d = (X0, Y3, X1 - X0, 118), (X0, Y3 + 142, X1 - X0, 118)
        elif v == "task":
            d, t = (X0, Y3, 314, h3), (X0 + 358, Y3, 314, h3)
        else:
            d, t = (X0, Y3, RX - 44 - X0, h3), (RX, Y3, RW, h3)
        self.rect("work", "card", *d, shadow=True)
        self.rect("task", "card", *t, shadow=True)
        small = h3 < 60
        dw, tw = d[2], t[2]
        if small:
            self.group("work", pad if dw > 90 else 8, h3 / 2 + 5, txt(0, 0, "Work directory" if dw >= 150 else "Work dir", "name"))
            self.group("task", pad if tw > 80 else 7, h3 / 2 + 5, txt(0, 0, "GC_CONTENT", "name mono") if tw >= 120 else txt(0, 0, "Task", "name"))
        else:
            self.group("work", pad, 27, txt(0, 0, "WORK DIRECTORY" if dw >= 150 else "WORK DIR", "tag amber"))
            self.group("task", pad, 27, txt(0, 0, "TASK", "tag blue"))
            self.group("task", pad, 46 if n else 50, txt(0, 0, "GC_CONTENT", "name mono"))

        # ---- the details of the parts that have room for them
        if v == "overview" and not n:
            self.group("drs", 18, 74, txt(0, 0, "each file in ~/drs is an object", "small"))
            self.rect("drs-screen", "pill", RX + 12, Y1 + 88, RW - 24, 72, 9)
            self.group("drs-screen", 14, 21, lines(["inputs/sequences.fa", "results/", "  sequences.gc.tsv"], "small mono", 19))
            self.group("tes", 18, 74, txt(0, 0, "queues the task and runs it", "small"))
            self.group("task", 18, 70, txt(0, 0, "awk, over the sequences", "small"))
            self.group("work", 18, 50, lines(["sequences.fa"], "small mono", 0) + txt(0, 20, "staged by Nextflow", "small"))
            self.group("work", 214, 50, lines(["sequences.gc.tsv"], "small mono", 0) + txt(0, 20, "written by the task", "small"))
        if v == "overview" and n:
            self.group("task", pad, 68, lines(["awk, over the sequences"], "small", 0))
            self.group("work", pad, 50, txt(0, 0, "sequences.fa", "code mono") + txt(0, 16, "from Nextflow", "small")
                       + txt(0, 40, "sequences.gc.tsv", "code mono") + txt(0, 56, "from the task", "small"))
        if v == "drs":
            self.group("drs", pad, 66 if n else 74, txt(0, 0, "what step 1 returns, shortened", "small"))
            self.rect("drs-screen", "pill", RX + inset, Y1 + (78 if n else 88), RW - 2 * inset, h1 - (86 if n else 100), 9)
            self.group("drs-screen", 8 if n else 11, 20 if n else 22, lines([
                "{", ' "id":', '   "inputs/sequences.fa",', ' "size": 373,', ' "checksums": [{', '   "type": "sha-256", … }],',
                ' "access_methods": [{', '   "type": "https",', '   "access_id": "https" }]', "}"] if n else [
                "{", '  "id": "inputs/sequences.fa",', '  "self_uri": "drs://localhost:5000/inputs/sequences.fa",', '  "size": 373,',
                '  "checksums": [{ "type": "sha-256", "checksum": "4d446d…" }],',
                '  "access_methods": [{ "type": "https", "access_id": "https" }]', "}"], "code mono", 18 if n else 19))
        if v == "tes":
            self.group("tes", pad, 66 if n else 74, txt(0, 0, "what step 3 sends, shortened", "small"))
            self.rect("tes-screen", "pill", RX + inset, Y2 + (78 if n else 86), RW - 2 * inset, 132 if n else 90, 9)
            self.group("tes-screen", 8 if n else 14, 20, lines([
                '{ "name": "GC_CONTENT (1)",', '  "executors": [{', '    "image": "none", … }],', '  "inputs": [{ "path":',
                '    "/work/sequences.fa" }, …],', '  "outputs": [ …, { "path":', '  "/work/sequences.gc.tsv" }]}'] if n else [
                '{ "name": "GC_CONTENT (1)",', '  "executors": [{ "image": "none", "command": ["bash", …] }],',
                '  "inputs":  [{ "path": "/work/sequences.fa", … }, …],', '  "outputs": [{ "path": "/work/sequences.gc.tsv", … }, …] }'],
                "code mono", 17))
            if n:
                self.group("tes", pad, 230, lines(["QUEUED → INITIALIZING", "→ RUNNING → COMPLETE"], "code mono blue", 17))
            else:
                x, svg = 0, ""
                for i, s in enumerate(["QUEUED", "INITIALIZING", "RUNNING", "COMPLETE"]):
                    w = len(s) * 6.4 + 20
                    svg += (txt(x - 11, 15, "→", "small", "middle") if i else "") + f'<rect class="part blue" x="{x:g}" y="0" width="{w:g}" height="22" rx="11"/>' + txt(x + w / 2, 15, s, "code mono", "middle")
                    x += w + 22
                self.group("tes", pad, 186, svg)
        if v == "task":
            if n:
                self.rect("task-screen", "pill", t[0] + 6, t[1] + 56, t[2] - 12, 54, 9)
                self.group("task-screen", 8, 21, lines(["awk -v OFS='\\t' '…' sequences.fa \\", "  > sequences.gc.tsv"], "code mono", 18))
                self.group("task", tw - pad, 46, txt(0, 0, "on the machine itself", "small", "end"))
                self.group("work", 130, 27, txt(0, 0, "as the task sees it, at /work", "small"))
                step, y0 = 15.5, 45
            else:
                self.rect("task-screen", "pill", t[0] + 12, t[1] + 62, t[2] - 24, 104, 9)
                self.group("task-screen", 14, 22, lines(["#!/bin/bash -ue", "awk -v OFS='\\t' '", "  { n += length($0); gc += gsub(…) } …",
                    "' sequences.fa > sequences.gc.tsv"], "code mono", 20))
                self.group("task", 18, 189, txt(0, 0, "run by nocontainer, on the machine itself", "small"))
                self.rect("work-screen", "pill", d[0] + 12, d[1] + 62, d[2] - 24, 136, 9)
                self.group("work", 18, 50, txt(0, 0, "as the task sees it, at /work", "small"))
                step, y0 = 23, 86
            files = [(".command.sh", "the script"), (".command.run", "Nextflow's wrapper"), ("sequences.fa", "the input, staged"),
                     ("sequences.gc.tsv", "the result"), (".exitcode", "0: it worked")]
            self.group("work", pad if n else 26, y0, "".join(txt(0, i * step, a, "code mono") + txt(126, i * step, b, "small") for i, (a, b) in enumerate(files)))

        # ---- the steps between Nextflow and the servers
        a, b = X0 + L + 4, RX - 4
        legs = {}
        def call(num, y, label, color, mono=False, back=False, cls="wire"):
            legs[num] = (b, y, a, y) if back else (a, y, b, y)
            self.wire(f"w{num}", *legs[num], cls=cls)
            wide = G >= 200
            self.boxes[v, f"s{num}"] = (a + 16, y - 13) if wide else ((a + b) / 2, y)
            self.group(f"s{num}", 0, 0, f'<circle class="{color}" r="8"/>' + txt(0, 3.8, str(num), "num", "middle"))
            if wide:
                self.group(f"s{num}", 14, 4, txt(0, 0, label, "small mono" if mono else "small"))
        if not tall:
            q = (18, 42, 66) if not n else (16, 39, 62)
        elif n:
            q = (70, 98, 162 if big else 128)
        else:
            q = (92, 124, 192 if big else 162)
        r = ((70, 96) if n else (36, 68)) if h2 >= 90 else (16, 36) if h2 < 60 else (18, 42)
        call(1, Y1 + q[0], "GET /ga4gh/drs/v1/objects/…", "green", mono=True)
        call(2, Y1 + q[1], "the file, from its access URL", "green", back=True)
        call(3, Y2 + r[0], "POST /v1/tasks", "blue", mono=True)
        call(5, Y2 + r[1], "GET /v1/tasks/… until done", "blue", mono=True)
        # Nextflow itself publishes, not the plugin: from its card, between the clients
        call(6, Y1 + q[2], "publishDir, into ~/drs/results", "amber", cls="wire dashed")
        if n and v == "overview":  # no room for labels in the gap: in the servers
            for box, y, s in [("drs", q[0], "GET /objects/…"), ("drs", q[1], "the file"), ("drs", q[2], "publish the result"),
                              ("tes", r[0], "POST /tasks"), ("tes", r[1], "GET /tasks/…")]:
                self.group(box, pad, y + 4, txt(0, 0, s, "small mono" if s[0] in "GP" else "small"))
        mx = RX + RW / 2
        legs[4] = (mx, Y2 + h2 + 2, mx, t[1] - 4)
        self.wire("w4", *legs[4])
        side = RW >= 200
        self.boxes[v, "s4"] = (mx + 18 if side else mx, (legs[4][1] + legs[4][3]) / 2 - (1 if side else 3))
        self.group("s4", 0, 0, '<circle class="blue" r="8"/>' + txt(0, 3.8, "4", "num", "middle"))
        if side:
            self.group("s4", 14, 4, txt(0, 0, "nocontainer", "small"))
        lx = X0 + min(L, dw) / 2
        self.wire("files", lx, Y2 + h2 + 4, lx, d[1] - 4, both=True, on=0 if stack else 1)
        if stack:
            self.wire("share", 200, t[1] + t[3] + 4, 200, d[1] - 4, both=True)
        else:
            self.wire("share", d[0] + dw + 4, Y3 + h3 / 2, t[0] - 4, Y3 + h3 / 2, both=True)

        # a dot that takes the steps in order
        out = ""
        for num, (x1, y1, x2, y2) in sorted(legs.items()):
            p0, p1 = round((num - 1) * 0.155, 3), round((num - 1) * 0.155 + 0.12, 3)
            out += (f'<g class="dot" opacity="0"><circle r="7" fill-opacity="0.22"/><circle r="3.5"/>'
                f'<animateMotion path="M{x1:g},{y1:g} L{x2:g},{y2:g}" keyPoints="0;0;1;1" keyTimes="0;{p0};{p1};1" calcMode="linear" dur="9s" repeatCount="indefinite"/>'
                f'<animate attributeName="opacity" values="0;1;0" keyTimes="0;{p0};{p1}" calcMode="discrete" dur="9s" repeatCount="indefinite"/></g>')
        self.dots[v] = out

        # what can be selected
        for area, name, x, y, w, h in [("nextflow", "Nextflow", X0, Y1, L, Y2 + h2 - Y1), ("drs", "DRS server", RX, Y1, RW, h1),
                                       ("tes", "TES server", RX, Y2, RW, h2), ("task", "Task and work directory", X0, Y3, X1 - X0, h3)]:
            self.areas.setdefault(area, {"area": area, "label": name, "v": {}})["v"][v] = [x, y, w, h]

def static(fig):
    """The overview, as an image."""
    out, dot = list(fig.static), fig.dots["overview"]
    for it in fig.items.values():
        if it["kind"] != "wire" and dot:
            out.append(dot)
            dot = ""
        *n, on = it["v"]["overview"]
        if not on:
            continue
        if it["kind"] == "rect":
            f = ' filter="url(#shadow)"' if it["shadow"] else ""
            out.append(f'<rect class="{it["cls"]}" x="{n[0]:g}" y="{n[1]:g}" width="{n[2]:g}" height="{n[3]:g}" rx="{it["rx"]}"{f}/>')
        elif it["kind"] == "wire":
            s = ' marker-start="url(#arrow)"' if it["both"] else ""
            out.append(f'<path class="{it["cls"]}" d="M{n[0]:g},{n[1]:g} L{n[2]:g},{n[3]:g}"{s} marker-end="url(#arrow)"/>')
        else:
            out.append(f'<g transform="translate({n[0]:g} {n[1]:g})">{it["svg"]}</g>')
    return "\n".join("  " + s for s in out)

wide, narrow = Figure(False), Figure(True)
W, H = wide.W, wide.H

head = f'''<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" width="{W}" height="{H}" role="img" aria-labelledby="title desc">
  <title id="title">How the demo runs a workflow over the GA4GH TES and DRS APIs</title>
  <desc id="desc">Nextflow runs drs.nf with the nf-ga4gh plugin. 1: the plugin's DRS client asks drs-lite, a GA4GH DRS server on port 5000, for the object behind a drs:// input. 2: it reads the file from the object's access URL, and Nextflow copies it into the task's work directory. 3: the plugin's TES client posts the task to Funnel, a GA4GH TES server on port 8000. 4: Funnel runs it with nocontainer; it reads sequences.fa and writes sequences.gc.tsv in the work directory. 5: the plugin asks Funnel for the task until it is done. 6: Nextflow publishes the result to ~/drs/results, a folder that drs-lite serves, so it is a DRS object too. All of it runs in a browser tab, in unkernel.wasm: Alpine Linux on an emulated aarch64 CPU, restored from a snapshot of about 51 MiB.</desc>
  <style>
    svg {{ --card: #ffffff; --stroke: #e2e8f0; --text: #0f172a; --muted: #64748b; --pill: #f8fafc; --pillstroke: #e2e8f0; --line: #94a3b8; --mod1: #ecfdf5; --mod2: #f0fdfa; --modstroke: #a7f3d0; --green: #16a34a; --amber: #d97706; --blue: #2563eb; --dot: #0d9488; --shadow: 0.07; }}
    @media (prefers-color-scheme: dark) {{ svg {{ --card: #161b22; --stroke: #30363d; --text: #e6edf3; --muted: #9198a1; --pill: #0d1117; --pillstroke: #30363d; --line: #6e7681; --mod1: #0f2a24; --mod2: #102a2a; --modstroke: #1f6f5c; --green: #3fb950; --amber: #f0b429; --blue: #79c0ff; --dot: #5eead4; --shadow: 0; }} }}
    text {{ font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", "Noto Sans", Helvetica, Arial, sans-serif; fill: var(--text); }}
    .mono {{ font-family: ui-monospace, SFMono-Regular, "SF Mono", Menlo, Consolas, "Liberation Mono", monospace; }}
    .tag {{ font-size: 10.5px; font-weight: 600; letter-spacing: 1.2px; }}
    .title {{ font-size: 17px; font-weight: 600; }}
    .name {{ font-size: 15px; font-weight: 600; }}
    .num {{ font-size: 10.5px; font-weight: 700; fill: var(--card); }}
    .muted {{ fill: var(--muted); }}
    .code {{ font-size: 10.5px; }}
    .dashed {{ stroke-dasharray: 5 4; }}
    .sub {{ font-size: 13px; fill: var(--muted); }}
    .small {{ font-size: 11.5px; fill: var(--muted); }}
    .card {{ fill: var(--card); stroke: var(--stroke); stroke-width: 1; }}
    .pill {{ fill: var(--pill); stroke: var(--pillstroke); stroke-width: 1; }}
    .module {{ fill: url(#module); stroke: var(--modstroke); stroke-width: 1; }}
    .wire {{ stroke: var(--line); stroke-width: 1.5; fill: none; }}
    .head {{ stroke: var(--line); stroke-width: 1.8; fill: none; stroke-linecap: round; stroke-linejoin: round; }}
    .shadow {{ flood-color: #0f172a; flood-opacity: var(--shadow); }}
    .mod1 {{ stop-color: var(--mod1); }} .mod2 {{ stop-color: var(--mod2); }}
    .green {{ fill: var(--green); }} .amber {{ fill: var(--amber); }} .blue {{ fill: var(--blue); }}
    .part {{ fill-opacity: 0.08; stroke-width: 1; stroke-opacity: 0.45; }}
    .part.green {{ stroke: var(--green); }} .part.blue {{ stroke: var(--blue); }}
    .dot {{ fill: var(--dot); }}
    @media (prefers-reduced-motion: reduce) {{ .dot {{ display: none; }} }}
  </style>
  <defs>
    <filter id="shadow" x="-5%" y="-10%" width="110%" height="130%">
      <feDropShadow class="shadow" dx="0" dy="1" stdDeviation="2"/>
    </filter>
    <linearGradient id="module" x1="0" y1="0" x2="1" y2="1">
      <stop class="mod1" offset="0"/><stop class="mod2" offset="1"/>
    </linearGradient>
    <marker id="arrow" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse">
      <path class="head" d="M1,1 L9,5 L1,9"/>
    </marker>
  </defs>
'''

# the page lights the step under way, arrowhead included
markers = "".join(f'''  <marker id="arrow-{color}" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="4.6" markerHeight="4.6" orient="auto-start-reverse">
      <path class="head {color}" d="M1,1 L9,5 L1,9"/>
    </marker>
  ''' for color in ["green", "blue", "amber"])

here = Path(__file__).resolve().parent
(here / "architecture.svg").write_text(head + static(wide) + "\n</svg>\n")
(here / "web/diagram.json").write_text(json.dumps({
    "inner": head[head.index("<title"):].replace("</defs>", markers + "</defs>"),  # the title, styles and markers
    **{name: {"size": [f.W, f.H], "static": "".join(f.static), "items": [{k: x for k, x in it.items() if k != "k"} for it in f.items.values()],
              "areas": list(f.areas.values())} for name, f in [("wide", wide), ("narrow", narrow)]},
}, ensure_ascii=False, separators=(",", ":")) + "\n")
