# Draws architecture.svg, the diagram at the top of README.md:
#   python3 architecture.py > architecture.svg
# It follows drs.nf through the two GA4GH APIs, in numbered steps.
W = 800
out, dots, legs = [], [], []
add = out.append

def card(x, y, w, h, rx=12):
    add(f'  <rect class="card" x="{x}" y="{y}" width="{w}" height="{h}" rx="{rx}" filter="url(#shadow)"/>')

def text(x, y, s, cls, anchor=None):
    a = f' text-anchor="{anchor}"' if anchor else ""
    add(f'  <text class="{cls}" x="{x:g}" y="{y:g}"{a}>{s}</text>')

def step(x, y, n, color):
    add(f'  <circle class="{color}" cx="{x}" cy="{y}" r="8"/>')
    text(x, y + 3.8, n, "num", "middle")

def wire(x1, y1, x2, y2, both=False, cls="wire"):
    start = ' marker-start="url(#arrow)"' if both else ""
    add(f'  <path class="{cls}" d="M{x1:g},{y1:g} L{x2:g},{y2:g}"{start} marker-end="url(#arrow)"/>')

LX, LW = 64, 216   # Nextflow, on the left
RX, RW = 520, 216  # the servers, on the right

def call(n, y, label, color, mono=False, back=False, cls="wire"):
    # one numbered step between Nextflow and a server
    a, b = LX + LW + 4, RX - 4
    leg = (b, y, a, y) if back else (a, y, b, y)
    wire(*leg, cls=cls)
    step(LX + LW + 20, y - 13, n, color)
    text(LX + LW + 34, y - 9, label, "small mono" if mono else "small")
    legs.append((n, leg))

# ---- the frame: the browser tab, and the machine in it
add("  <!-- Browser tab -->")
card(16, 16, 768, 588, 18)
text(40, 47, "YOUR BROWSER TAB", "tag muted")
x = 760
for s in ["DRS objects", "TES tasks", "Terminal"]:
    w = len(s) * 6.5 + 24
    x -= w
    add(f'  <rect class="pill" x="{x:g}" y="32" width="{w:g}" height="22" rx="11"/>')
    text(x + w / 2, 47, s, "small", "middle")
    x -= 8
add("")
add("  <!-- unkernel.wasm: Linux and an aarch64 CPU in WebAssembly -->")
add('  <rect class="module" x="40" y="68" width="720" height="488" rx="16"/>')
text(LX, 100, "unkernel.wasm", "name mono")
text(RX + RW, 100, "Alpine Linux on an emulated aarch64 CPU", "sub", "end")
text(400, 584, "Restored from a snapshot of about 51 MiB, with all of this already running. Nothing leaves the tab.", "small", "middle")

# ---- Nextflow, with the plugin's two clients
add("")
add("  <!-- Nextflow -->")
Y1, Y2, Y3 = 120, 304, 446  # DRS, TES, and the task
card(LX, Y1, LW, 280)
text(LX + 18, Y1 + 27, "WORKFLOW", "tag amber")
text(LX + 18, Y1 + 50, "Nextflow", "title")
text(LX + LW - 18, Y1 + 50, "run drs.nf", "small mono", "end")
for y, h, name, color, lines in [
    (Y1 + 66, 78, "DRS client", "green", ["turns drs:// inputs", "into files"]),
    (Y2, 84, "TES client", "blue", ["turns each process", "into a TES task"]),
]:
    add(f'  <rect class="part {color}" x="{LX + 12}" y="{y}" width="{LW - 24}" height="{h}" rx="9"/>')
    text(LX + 26, y + 26, name, "name")
    text(LX + LW - 24, y + 26, "nf-ga4gh", "small mono", "end")
    for i, s in enumerate(lines):
        text(LX + 26, y + 48 + i * 18, s, "sub")

# ---- the servers
add("")
add("  <!-- The servers -->")
card(RX, Y1, RW, 172)
text(RX + 18, Y1 + 27, "GA4GH DRS SERVER", "tag green")
text(RX + 18, Y1 + 50, "drs-lite", "title")
text(RX + RW - 18, Y1 + 50, ":5000", "small mono", "end")
text(RX + 18, Y1 + 74, "each file in ~/drs is an object", "small")
add(f'  <rect class="pill" x="{RX + 12}" y="{Y1 + 88}" width="{RW - 24}" height="72" rx="9"/>')
for i, s in enumerate(["inputs/sequences.fa", "results/", "  sequences.gc.tsv"]):
    text(RX + 26 + (14 if s[0] == " " else 0), Y1 + 109 + i * 19, s.strip(), "small mono")
card(RX, Y2, RW, 96)
text(RX + 18, Y2 + 27, "GA4GH TES SERVER", "tag blue")
text(RX + 18, Y2 + 50, "Funnel", "title")
text(RX + RW - 18, Y2 + 50, ":8000", "small mono", "end")
text(RX + 18, Y2 + 74, "queues the task and runs it", "small")

# ---- the task, and the directory it shares with Nextflow
add("")
add("  <!-- The task -->")
card(RX, Y3, RW, 86)
text(RX + 18, Y3 + 27, "TASK", "tag blue")
text(RX + 18, Y3 + 50, "GC_CONTENT", "name mono")
text(RX + 18, Y3 + 70, "awk, over the sequences", "small")
card(LX, Y3, 408, 86)
text(LX + 18, Y3 + 27, "WORK DIRECTORY", "tag amber")
text(LX + 18, Y3 + 50, "sequences.fa", "small mono")
text(LX + 18, Y3 + 70, "copied in by Nextflow", "small")
text(LX + 214, Y3 + 50, "sequences.gc.tsv", "small mono")
text(LX + 214, Y3 + 70, "written by the task", "small")

# ---- the steps
add("")
add("  <!-- The steps -->")
call(1, Y1 + 92, "GET /ga4gh/drs/v1/objects/…", "green", mono=True)
call(2, Y1 + 124, "the file, from its access URL", "green", back=True)
call(3, Y2 + 36, "POST /v1/tasks", "blue", mono=True)
wire(RX + RW / 2, Y2 + 98, RX + RW / 2, Y3 - 4)
step(RX + RW / 2 + 18, Y3 - 24, 4, "blue")
text(RX + RW / 2 + 32, Y3 - 20, "nocontainer", "small")
legs.append((4, (RX + RW / 2, Y2 + 98, RX + RW / 2, Y3 - 4)))
call(5, Y2 + 68, "GET /v1/tasks/… until done", "blue", mono=True)
# Nextflow itself publishes, not the plugin: from its card, between the clients
call(6, Y1 + 162, "publishDir, into ~/drs/results", "amber", cls="wire dashed")
wire(LX + LW / 2, Y1 + 284, LX + LW / 2, Y3 - 4, both=True)
wire(LX + 412, Y3 + 43, RX - 4, Y3 + 43, both=True)

# ---- a dot that takes the steps in order
DUR = 9
for n, (x1, y1, x2, y2) in legs:
    a, b = round((n - 1) * 0.155, 3), round((n - 1) * 0.155 + 0.12, 3)
    dots.append(f'  <g class="dot" opacity="0"><circle r="7" fill-opacity="0.22"/><circle r="3.5"/>'
        f'<animateMotion path="M{x1:g},{y1:g} L{x2:g},{y2:g}" keyPoints="0;0;1;1" keyTimes="0;{a};{b};1" calcMode="linear" dur="{DUR}s" repeatCount="indefinite"/>'
        f'<animate attributeName="opacity" values="0;1;0" keyTimes="0;{a};{b}" calcMode="discrete" dur="{DUR}s" repeatCount="indefinite"/></g>')
add("")
add("  <!-- flow -->")
out += dots
H = 620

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
print(head + "\n".join(out) + "\n</svg>")
