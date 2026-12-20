# Draws architecture.svg, the diagram at the top of README.md:
#   python3 assets/architecture.py > assets/architecture.svg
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

# ---- your machine
add("  <!-- Your machine -->")
card(40, 20, 720, 104, 14)
text(400.0, 48, "YOUR MACHINE: LAPTOP, HPC LOGIN NODE, CI", "tag blue", "middle")
text(400.0, 72, "Nextflow", "title", "middle")
pills(86, ["nextflow run main.nf", "process.executor = 'tes'", "tes.endpoint", "drs:// inputs"], 40, 760)

# ---- the plugin
add("")
add("  <!-- The nf-ga4gh plugin -->")
MY, MH = 164, 238
wire("M400,126 L400,{}".format(MY - 4))
wire_label(400, 144, "loads the plugin")
add(f'  <rect class="module" x="40" y="{MY}" width="720" height="{MH}" rx="16"/>')
text(64, MY + 34, "nf-ga4gh", "title mono", None, ' font-size="16"')
text(736, MY + 34, "a Nextflow plugin for GA4GH APIs", "sub", "end")
CY, CH = MY + 56, 160
TX, TW = 64, 400
DX, DW = 488, 248
card(TX, CY, TW, CH)
text(TX + 20, CY + 28, "TES EXECUTOR", "tag green")
badge(TX + TW - 86, CY + 13, 70, "TES 1.1", "green")
text(TX + 20, CY + 52, "Each Nextflow task becomes a TES task", "title", None, ' font-size="15"')
for i, s in enumerate(["command, container, CPUs, memory and disk",
                       "inputs, outputs and output glob patterns",
                       "polls each task's state, cancels on Ctrl-C",
                       "basic, API key or OAuth authentication"]):
    text(TX + 20, CY + 78 + i * 20, s, "sub")
card(DX, CY, DW, CH)
text(DX + 20, CY + 28, "DRS FILE SYSTEM", "tag amber")
text(DX + 20, CY + 52, "drs:// paths", "title mono", None, ' font-size="15"')
for i, s in enumerate(["as process inputs and", "outputs, resolved over", "the DRS API, or passed", "to the TES server as-is"]):
    text(DX + 20, CY + 78 + i * 20, s, "sub")

# ---- servers
add("")
add("  <!-- GA4GH servers -->")
SY, SH = MY + MH + 48, 112
SX, SW = 40, 424
RX, RW = 488, 272
tx, dx = TX + TW / 2, DX + DW / 2
wire(f"M{tx},{CY+CH+2} L{tx},{SY-4}")
wire_label(tx, (MY + MH + SY) / 2, "TES API")
wire(f"M{dx},{CY+CH+2} L{dx},{SY-4}")
wire_label(dx, (MY + MH + SY) / 2, "DRS API")
card(SX, SY, SW, SH, 14)
text(SX + 24, SY + 28, "TES SERVER", "tag green")
text(SX + 24, SY + 52, "Runs each task in its container", "title", None, ' font-size="15"')
pills(SY + 68, ["Funnel", "TESK", "Poiesis", "any TES 1.1 server"], SX, SX + SW)
card(RX, SY, RW, SH, 14)
text(RX + 24, SY + 28, "DRS SERVER", "tag amber")
text(RX + 24, SY + 52, "Data objects by ID", "title", None, ' font-size="15"')
pills(SY + 68, ["Syfon", "any DRS server"], RX, RX + RW)

# ---- shared work directory
add("")
add("  <!-- The shared work directory -->")
WY = SY + SH + 48
wire(f"M{tx},{SY+SH+2} L{tx},{WY-4}")
wire_label(tx, (SY + SH + WY) / 2, "task files")
card(40, WY, 720, 100, 14)
text(400.0, WY + 28, "SHARED WORK DIRECTORY", "tag blue", "middle")
text(400.0, WY + 52, "Nextflow and the TES server both read and write it", "title", "middle", ' font-size="15"')
pills(WY + 64, ["S3", "Azure Blob Storage", "a shared file system"], 40, 760)

H = WY + 100 + 20

# moving dots: one task's trip
def dot(path, begin, frac0, frac1, dur=5):
    add(f'  <g class="dot" opacity="0"><circle r="7" fill-opacity="0.22"/><circle r="3.5"/>'
        f'<animateMotion path="{path}" keyPoints="0;0;1;1" keyTimes="0;{frac0};{frac1};1" calcMode="linear" dur="{dur}s" repeatCount="indefinite"/>'
        f'<animate attributeName="opacity" values="0;1;0" keyTimes="0;{frac0};{frac1}" calcMode="discrete" dur="{dur}s" repeatCount="indefinite"/></g>')

add("")
add("  <!-- flow -->")
dot(f"M400,126 L400,{MY}", 0, 0.02, 0.14)
dot(f"M{tx},{CY+CH} L{tx},{SY}", 0, 0.25, 0.4)
dot(f"M{dx},{CY+CH} L{dx},{SY}", 0, 0.25, 0.4)
dot(f"M{tx},{SY+SH} L{tx},{WY}", 0, 0.55, 0.7)

head = f'''<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" width="{W}" height="{H}" role="img" aria-labelledby="title desc">
  <title id="title">How nf-ga4gh fits together</title>
  <desc id="desc">Nextflow, on a laptop, an HPC login node or a CI runner, loads the nf-ga4gh plugin. Its TES executor turns each Nextflow task into a GA4GH TES task, with the command, container, resources, inputs, outputs and output glob patterns, submits it to a TES server such as Funnel, TESK or Poiesis over the TES API, and polls its state. Its DRS file system lets drs:// paths be process inputs and outputs, resolved over the DRS API from a DRS server such as Syfon, or passed to the TES server as they are. The TES server runs each task in its container and reads and writes the task's files in a shared work directory, such as S3, Azure Blob Storage or a shared file system, which Nextflow reads and writes too.</desc>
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
