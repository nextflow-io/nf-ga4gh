# Draws architecture.svg, the diagram at the top of README.md:
#   python3 architecture.py > architecture.svg
W = 800
out = []
add = out.append

def card(x, y, w, h, rx=12):
    add(f'  <rect class="card" x="{x}" y="{y}" width="{w}" height="{h}" rx="{rx}" filter="url(#shadow)"/>')

def text(x, y, s, cls, anchor=None, extra=""):
    a = f' text-anchor="{anchor}"' if anchor else ""
    add(f'  <text class="{cls}" x="{x}" y="{y}"{a}{extra}>{s}</text>')

def badge(x, y, w, label, color):
    add(f'  <rect class="badge {color}" x="{x}" y="{y}" width="{w}" height="22" rx="11"/>')
    text(x + w / 2, y + 15, label, f"badge-text {color}", "middle")

def pills(y, items, x0, x1, h=26, gap=8, cls="small"):
    # lay pills out centred between x0 and x1; width from text length
    widths = [len(s) * 6.5 + 26 for s in items]
    assert sum(widths) + gap * (len(items) - 1) <= x1 - x0 - 24, items
    total = sum(widths) + gap * (len(items) - 1)
    x = x0 + (x1 - x0 - total) / 2
    for s, w in zip(items, widths):
        add(f'  <rect class="pill" x="{x:.1f}" y="{y}" width="{w:.1f}" height="{h}" rx="{h/2}"/>')
        text(f"{x + w/2:.1f}", y + 17, s, cls, "middle")
        x += w + gap

def wire_label(x, y, s):
    # an opaque pill over the middle of a wire, drawn after it: SVG paints in
    # document order, so the wire seems to pass behind the label
    w = len(s) * 6.5 + 22
    add(f'  <rect class="pill" x="{x - w/2:.1f}" y="{y - 11}" width="{w:.1f}" height="22" rx="11"/>')
    text(f"{x:.1f}", y + 4, s, "small", "middle")

def wire(d, label=None, lx=None, ly=None, anchor="start"):
    add(f'  <path class="wire" d="{d}" marker-end="url(#arrow)"/>')
    if label:
        text(lx, ly, label, "small mono", anchor)

# ---- browser tab
add("  <!-- Browser tab -->")
card(40, 20, 720, 104, 14)
text(400.0, 48, "YOUR BROWSER TAB", "tag blue", "middle")
text(400.0, 72, "The demo page", "title", "middle")
pills(86, ["xterm.js terminal", "TES tasks and DRS objects", "snapshot decoded in Web Workers", "themes"], 40, 760)

# ---- unkernel module
add("")
add("  <!-- unkernel.wasm: Linux and an aarch64 CPU in WebAssembly -->")
MY, MH = 164, 408
add(f'  <rect class="module" x="40" y="{MY}" width="720" height="{MH}" rx="16"/>')
text(64, MY + 34, "unkernel.wasm", "title mono", None, ' font-size="16"')
text(736, MY + 34, "Alpine Linux on an emulated aarch64 CPU", "sub", "end")

CY, CH, CW = MY + 58, 176, 188
cols = [64, 306, 548]
# card 1: terminal
card(cols[0], CY, CW, CH)
text(cols[0] + 20, CY + 28, "TERMINAL", "tag green")
text(cols[0] + 20, CY + 52, "nextflow run", "title mono", None, ' font-size="15"')
for i, s in enumerate(["bash in a pty", "a small client hands", "the run to the JVM", "over fifos"]):
    text(cols[0] + 20, CY + 78 + i * 20, s, "sub")
# card 2: warm JVM
card(cols[1], CY, CW, CH)
text(cols[1] + 20, CY + 28, "WARM JVM", "tag amber")
badge(cols[1] + CW - 72, CY + 13, 56, "warm", "amber")
text(cols[1] + 20, CY + 52, "Nextflow", "title", None, ' font-size="15"')
for i, s in enumerate(["+ the nf-ga4gh plugin", "kept in the snapshot", "plugin loaded once", "submits TES tasks"]):
    text(cols[1] + 20, CY + 78 + i * 20, s, "sub")
# card 3: Funnel
card(cols[2], CY, CW, CH)
text(cols[2] + 20, CY + 28, "TES SERVER", "tag blue")
text(cols[2] + 20, CY + 52, "Funnel", "title", None, ' font-size="15"')
for i, s in enumerate(["slim build", "local backend, BoltDB", "runs each task with", "nocontainer"]):
    text(cols[2] + 20, CY + 78 + i * 20, s, "sub")

# wires between cards
wy = CY + 64
wire(f"M{cols[0]+CW+2},{wy} L{cols[1]-4},{wy}")
text((cols[0] + CW + cols[1]) / 2, wy - 8, "fifo", "small", "middle")
wire(f"M{cols[1]+CW+2},{wy} L{cols[2]-4},{wy}")
text((cols[1] + CW + cols[2]) / 2, wy - 8, "TES", "small", "middle")
text((cols[1] + CW + cols[2]) / 2, wy + 16, ":8000", "small", "middle")

# the DRS server, under the JVM that reads from it
DY = CY + CH + 26
jx = cols[1] + CW / 2
wire(f"M{jx},{CY+CH+2} L{jx},{DY-4}")
text(jx + 8, DY - 9, "drs:// :5000", "small", None)
add(f'  <rect class="card" x="{cols[1]}" y="{DY}" width="{CW}" height="44" rx="10"/>')
text(cols[1] + 16, DY + 27, "DRS", "tag blue")
text(cols[1] + 52, DY + 27, "drs-lite, ~/drs", "small mono")

# tasks row under Funnel... across the module bottom
TY = DY + 44 + 16
fx = cols[2] + CW / 2
wire(f"M{fx},{CY+CH+2} L{fx},{TY-4}")
add(f'  <rect class="card" x="{cols[1]}" y="{TY}" width="{cols[2]+CW-cols[1]}" height="44" rx="10"/>')
text(cols[1] + 20, TY + 27, "TASKS", "tag green")
text(cols[1] + 80, TY + 27, "SAY (1), SAY (2): bash .command.run, no container", "small mono")
# terminal output back
add(f'  <rect class="card" x="{cols[0]}" y="{TY}" width="{CW}" height="44" rx="10"/>')
text(cols[0] + 20, TY + 27, "hello wasm, hello linux", "small mono")
wire(f"M{cols[1]-4},{TY+22} L{cols[0]+CW+4},{TY+22}")

# browser -> terminal and task table -> Funnel
wire(f"M{cols[0]+CW/2},126 L{cols[0]+CW/2},{CY-4}")
wire_label(cols[0] + CW / 2, 144, "keys and output")
wire(f"M{fx},126 L{fx},{CY-4}")
wire_label(fx, 144, "GET /v1/tasks")

# ---- snapshot
add("")
add("  <!-- The snapshot -->")
SY = MY + MH + 40
wire(f"M400,{SY-4} L400,{MY+MH+4}")
wire_label(400, (MY + MH + SY) / 2, "restored from")
card(40, SY, 720, 100, 14)
text(400.0, SY + 28, "SNAPSHOT", "tag blue", "middle")
text(400.0, SY + 52, "demo.snap.zst: the whole machine, already running", "title", "middle", ' font-size="15"')
pills(SY + 64, ["about 94 MiB", "restores in about 2 s", "servers and JVM running", "nothing leaves the tab"], 40, 760)

H = SY + 100 + 20

# moving dots: one trip around the flow
def dot(path, begin, frac0, frac1, dur=6):
    add(f'  <g class="dot" opacity="0"><circle r="7" fill-opacity="0.22"/><circle r="3.5"/>'
        f'<animateMotion path="{path}" keyPoints="0;0;1;1" keyTimes="0;{frac0};{frac1};1" calcMode="linear" dur="{dur}s" repeatCount="indefinite"/>'
        f'<animate attributeName="opacity" values="0;1;0" keyTimes="0;{frac0};{frac1}" calcMode="discrete" dur="{dur}s" repeatCount="indefinite"/></g>')

add("")
add("  <!-- flow -->")
dot(f"M{cols[0]+CW/2},126 L{cols[0]+CW/2},{CY}", 0.5, 0.0, 0.1)
dot(f"M{cols[0]+CW},{wy} L{cols[1]},{wy}", 0.5, 0.12, 0.25)
dot(f"M{cols[1]+CW},{wy} L{cols[2]},{wy}", 0.5, 0.28, 0.42)
dot(f"M{fx},{CY+CH} L{fx},{TY}", 0.5, 0.45, 0.55)
dot(f"M{cols[1]},{TY+22} L{cols[0]+CW},{TY+22}", 0.5, 0.6, 0.72)

head = f'''<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" width="{W}" height="{H}" role="img" aria-labelledby="title desc">
  <title id="title">How the nf-ga4gh browser demo fits together</title>
  <desc id="desc">The demo page runs unkernel.wasm, Linux on an emulated aarch64 CPU in WebAssembly, restored from a snapshot of about 94 MiB in which a Nextflow JVM with the nf-ga4gh plugin, the Funnel TES server and the drs-lite DRS server are already running. Typing nextflow run in the page's terminal hands the run to the warm JVM over fifos; nf-ga4gh submits each task to Funnel over the TES API on port 8000; Funnel runs the tasks with nocontainer, and their output returns to the terminal. For drs:// inputs, nf-ga4gh asks drs-lite on port 5000, which serves the files under ~/drs as DRS objects. The page's panel shows Funnel's tasks and drs-lite's objects. Nothing leaves the browser tab.</desc>
  <style>
    svg {{ --card: #ffffff; --stroke: #e2e8f0; --text: #0f172a; --muted: #64748b; --pill: #f8fafc; --pillstroke: #e2e8f0; --line: #94a3b8; --mod1: #ecfdf5; --mod2: #f0fdfa; --modstroke: #a7f3d0; --green: #16a34a; --amber: #d97706; --blue: #2563eb; --dot: #0d9488; --shadow: 0.07; }}
    @media (prefers-color-scheme: dark) {{ svg {{ --card: #161b22; --stroke: #30363d; --text: #e6edf3; --muted: #9198a1; --pill: #0d1117; --pillstroke: #30363d; --line: #6e7681; --mod1: #0f2a24; --mod2: #102a2a; --modstroke: #1f6f5c; --green: #3fb950; --amber: #f0b429; --blue: #79c0ff; --dot: #5eead4; --shadow: 0; }} }}
    text {{ font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", "Noto Sans", Helvetica, Arial, sans-serif; fill: var(--text); }}
    .mono {{ font-family: ui-monospace, SFMono-Regular, "SF Mono", Menlo, Consolas, "Liberation Mono", monospace; }}
    .tag {{ font-size: 10.5px; font-weight: 600; letter-spacing: 1.2px; }}
    .title {{ font-size: 17px; font-weight: 600; }}
    .sub {{ font-size: 13px; fill: var(--muted); }}
    .small {{ font-size: 11.5px; fill: var(--muted); }}
    .card {{ fill: var(--card); stroke: var(--stroke); stroke-width: 1; }}
    .pill {{ fill: var(--pill); stroke: var(--pillstroke); stroke-width: 1; }}
    .module {{ fill: url(#module); stroke: var(--modstroke); stroke-width: 1; }}
    .wire {{ stroke: var(--line); stroke-width: 1.5; fill: none; }}
    .head {{ stroke: var(--line); stroke-width: 1.8; fill: none; stroke-linecap: round; stroke-linejoin: round; }}
    .shadow {{ flood-color: #0f172a; flood-opacity: var(--shadow); }}
    .mod1 {{ stop-color: var(--mod1); }} .mod2 {{ stop-color: var(--mod2); }}
    .badge {{ stroke-width: 1; fill-opacity: 0.12; stroke-opacity: 0.45; }}
    .badge-text {{ font-size: 11.5px; font-weight: 600; }}
    text.green {{ fill: var(--green); }} rect.green {{ fill: var(--green); stroke: var(--green); }}
    text.amber {{ fill: var(--amber); }} rect.amber {{ fill: var(--amber); stroke: var(--amber); }}
    text.blue {{ fill: var(--blue); }} rect.blue {{ fill: var(--blue); stroke: var(--blue); }}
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
