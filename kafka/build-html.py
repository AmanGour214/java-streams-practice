#!/usr/bin/env python3
"""Turn kafka-notes.md into the interactive Kafka notes page (index.html).

Edit the Markdown, then run:  python3 build-html.py

How the Markdown is read:
  "# Section N: Title"      -> a section
  "## N.M Title"            -> a topic card inside it
  "### Explanation" etc.    -> a tab on the card (see KINDS below)
  any other "### Heading"   -> a sub-heading inside the current tab
"""
import json
import pathlib
import re

import markdown

HERE = pathlib.Path(__file__).resolve().parent
SRC = HERE / "kafka-notes.md"
OUT = HERE / "index.html"

KINDS = [
    ("explanation", "explain"),
    ("points to tell", "points"),
    ("interview answer", "answer"),
    ("mistakes i made", "mistakes"),
    ("my question", "questions"),
    ("likely interview", "likely"),
    ("tip", "tip"),
]


def md(text):
    out = markdown.markdown(text, extensions=["tables", "fenced_code", "sane_lists"])
    out = out.replace("<table>", '<div class="scroll"><table>').replace("</table>", "</table></div>")
    return out


def inline(text):
    return re.sub(r"^<p>|</p>$", "", md(text).strip())


def parse(src):
    progress, sections = [], []
    sec = topic = part = None
    in_code = in_progress = False

    for line in src.splitlines():
        if line.startswith("```"):
            in_code = not in_code
        if not in_code:
            if line.startswith("## Progress"):
                in_progress = True
                continue
            if in_progress:
                m = re.match(r"^\|\s*(\d+)\s*\|\s*(.+?)\s*\|\s*(.*?)\s*\|$", line)
                if m:
                    progress.append({"num": int(m[1]), "name": m[2], "status": m[3]})
                if line.startswith("# "):
                    in_progress = False
                else:
                    continue
            m = re.match(r"^# Section (\d+): (.+)$", line)
            if m:
                sec = {"num": int(m[1]), "title": m[2], "intro": "", "topics": []}
                sections.append(sec)
                topic = part = None
                continue
            if sec is None:
                continue
            m = re.match(r"^## (\d+\.\d+) (.+)$", line)
            if m:
                topic = {"num": m[1], "id": "t" + m[1].replace(".", "-"), "title": m[2], "parts": []}
                sec["topics"].append(topic)
                part = None
                continue
            m = re.match(r"^### (.+)$", line)
            if m and topic is not None:
                head = m[1].strip()
                kind = next((k for needle, k in KINDS if head.lower().startswith(needle)), None)
                if kind:
                    part = next((x for x in topic["parts"] if x["kind"] == kind), None)
                    if part is None:
                        part = {"kind": kind, "src": ""}
                        topic["parts"].append(part)
                    continue
                line = "#### " + head
            if line.strip() == "---":
                continue
        if topic is None:
            sec["intro"] += line + "\n"
            continue
        if part is None:
            if not line.strip():
                continue
            part = {"kind": "explain", "src": ""}
            topic["parts"].append(part)
        part["src"] += line + "\n"

    for s in sections:
        s["intro"] = md(s["intro"].strip())
        for t in s["topics"]:
            for p in t["parts"]:
                text = p.pop("src").strip()
                if p["kind"] == "likely":
                    p["cards"] = []
                    for l in text.splitlines():
                        m = re.match(r"^- \*\*(.+?)\*\*\s*→\s*(.+)$", l.strip())
                        if m:
                            p["cards"].append({"q": inline(m[1]), "a": inline(m[2])})
                if p["kind"] == "points":
                    p["items"] = [inline(l[2:]) for l in text.splitlines() if l.startswith("- ")]
                p["html"] = md(text)
    return progress, sections


def hero_svg():
    """The cluster picture: producers -> brokers (partitions + replicas) -> consumers."""
    bx = [172, 262, 352]
    out = []
    for b, x in enumerate(bx):
        out.append(f'<rect x="{x}" y="58" width="78" height="250" rx="10" class="broker"/>')
        out.append(f'<text x="{x + 39}" y="82" class="lbl" text-anchor="middle">Broker {b + 1}</text>')
        for p in range(3):
            y = 100 + p * 66
            lead = p == b
            out.append(f'<text x="{x + 10}" y="{y + 12}" class="tiny">orders-{p}</text>')
            if lead:
                out.append(f'<text x="{x + 10}" y="{y + 50}" class="tiny" style="fill:#1d2bd8;font-weight:700">leader</text>')
            for i in range(5):
                cls = "cell lead" if lead else "cell"
                if i == 4:
                    cls += " new"
                out.append(f'<rect x="{x + 10 + i * 12}" y="{y + 20}" width="10" height="16" rx="2" class="{cls}"/>')
    paths = [
        "M112 108 C140 108 150 132 182 132",
        "M112 262 C190 262 300 300 362 268",
        "M240 132 C300 60 400 70 450 108",
        "M420 268 C440 268 440 262 450 262",
    ]
    for i, d in enumerate(paths):
        out.append(f'<path d="{d}" class="flow"/>')
        out.append(
            f'<circle r="4.5" class="dot"><animateMotion dur="{2.4 + i * 0.35}s" '
            f'repeatCount="indefinite" path="{d}"/></circle>'
        )
    boxes = [(8, 84, "Order service"), (8, 238, "Web app")]
    boxes2 = [(450, 84, "Billing"), (450, 238, "Analytics")]
    for x, y, t in boxes:
        out.append(f'<rect x="{x}" y="{y}" width="104" height="48" rx="10" class="app"/>')
        out.append(f'<text x="{x + 52}" y="{y + 29}" class="lbl" text-anchor="middle">{t}</text>')
    for x, y, t in boxes2:
        out.append(f'<rect x="{x}" y="{y}" width="104" height="48" rx="10" class="app cons"/>')
        out.append(f'<text x="{x + 52}" y="{y + 29}" class="lbl" text-anchor="middle">{t}</text>')
    out.insert(0, '<rect x="158" y="20" width="286" height="306" rx="16" class="cluster"/>'
                  '<text x="301" y="44" class="cap" text-anchor="middle">Kafka cluster · topic "orders"</text>')
    out.append('<text x="60" y="166" class="cap" text-anchor="middle">Producers</text>')
    out.append('<text x="502" y="166" class="cap" text-anchor="middle">Consumers</text>')
    return (
        '<svg id="hero-svg" viewBox="0 0 562 340" role="img" '
        'aria-label="Producers write to partitions spread over three brokers; consumers read from them">'
        + "".join(out) + "</svg>"
    )


TEMPLATE = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Kafka notes</title>
<meta name="claude:search" content="Personal Kafka study notes for interview preparation. Each topic has tabs for the explanation, key points, a model interview answer, past mistakes and practice questions, plus small interactive demos and a flip-card revision deck. Clean white study-guide look with a drawn Kafka cluster at the top.">
<link rel="preconnect" href="https://fonts.googleapis.com">
<link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
<link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700&family=Spectral:wght@500;600&display=swap" rel="stylesheet">
<style>
:root{color-scheme:light dark;
--bg:light-dark(#ffffff,#0d0e18);--ink:light-dark(#14110f,#e9e9f2);--mute:light-dark(#5d6270,#a3a7b8);
--line:light-dark(#e3e5ec,#262a3d);--soft:light-dark(#f4f5f8,#151829);--soft2:light-dark(#eceef4,#1c2036);
--acc:light-dark(#1d2bd8,#8f98ff);--acc-soft:light-dark(#eef0ff,#191d3f);--on-acc:light-dark(#ffffff,#0d0e18);
--warn:light-dark(#b4232c,#ff8a8f);--warn-soft:light-dark(#fff1f1,#2a1519);
--ok:light-dark(#11755a,#5fd3ad);--ok-soft:light-dark(#ebf8f3,#10261f);
--gold:light-dark(#8a5a00,#f0c35b);--gold-soft:light-dark(#fff7e3,#2a2210)}
:root[data-theme=light]{color-scheme:light}:root[data-theme=dark]{color-scheme:dark}
*{box-sizing:border-box;min-width:0}
html{scroll-behavior:smooth;scroll-padding-top:84px}
body{margin:0;background:var(--bg);color:var(--ink);font:16px/1.6 Inter,system-ui,-apple-system,"Segoe UI",Roboto,sans-serif;overflow-x:clip}
h1,h2,h3{font-family:Spectral,Georgia,serif;font-weight:600;line-height:1.1;margin:0}
a{color:var(--acc)}
code{font:.88em/1.4 ui-monospace,SFMono-Regular,Menlo,Consolas,monospace;background:var(--soft2);padding:1px 5px;border-radius:5px;overflow-wrap:anywhere}
pre{background:var(--soft);border:1px solid var(--line);border-radius:10px;padding:14px 16px;overflow-x:auto;line-height:1.4}
pre code{background:none;padding:0;font-size:13.5px;overflow-wrap:normal}
.scroll{overflow-x:auto;margin:14px 0}
table{border-collapse:collapse;font-size:15px;width:100%}
th,td{border-bottom:1px solid var(--line);padding:8px 12px;text-align:left;vertical-align:top}
th{background:var(--soft);font-weight:600}
blockquote{margin:14px 0;padding:14px 20px;border-radius:12px;background:var(--acc-soft);border-left:4px solid var(--acc)}
blockquote p{margin:8px 0}
button,select,input{font:inherit;font-size:16px;color:var(--ink)}
button{cursor:pointer;min-height:44px;padding:0 16px;border-radius:10px;border:1px solid var(--line);background:var(--bg);font-weight:500}
button:hover{border-color:var(--acc)}
button.pri{background:var(--acc);color:var(--on-acc);border-color:var(--acc)}
input,select{min-height:44px;padding:0 12px;border-radius:10px;border:1px solid var(--line);background:var(--bg)}
:focus-visible{outline:3px solid var(--acc);outline-offset:2px}
.band{padding-block:clamp(28px,4vw,56px);padding-left:max(5vw,16px);padding-right:max(5vw,16px)}
.wrap{max-width:1240px;margin:0 auto}

/* hero */
.hero{background:light-dark(#1d2bd8,#161d9a);color:#fff}
.hero .wrap{display:grid;grid-template-columns:minmax(0,1fr) minmax(0,1.15fr);gap:clamp(20px,4vw,56px);align-items:center}
.hero h1{font-size:clamp(36px,5vw,54px);line-height:1.05}
.hero p{font-size:17px;max-width:46ch;opacity:.92}
.meter{margin-top:22px;max-width:420px}
.meter .bar{height:10px;background:rgba(255,255,255,.25);border-radius:9px;overflow:hidden}
.meter .bar i{display:block;height:100%;background:#fff;border-radius:9px;transition:width .4s}
.meter small{display:block;margin-top:8px;font-size:14px;opacity:.9}
.hero .go{margin-top:22px;display:flex;flex-wrap:wrap;gap:10px}
.hero .go a{display:inline-flex;align-items:center;min-height:44px;padding:0 18px;border-radius:10px;background:#fff;color:#1d2bd8;font-weight:600;text-decoration:none}
.hero .go a.ghost{background:transparent;color:#fff;border:1px solid rgba(255,255,255,.6)}
#hero-svg{width:100%;height:auto;display:block}
#hero-svg .cluster{fill:rgba(255,255,255,.1);stroke:rgba(255,255,255,.45);stroke-dasharray:5 5}
#hero-svg .broker{fill:#fff;stroke:none}
#hero-svg .app{fill:#0f178f;stroke:rgba(255,255,255,.5)}
#hero-svg .app.cons{fill:#121a9e}
#hero-svg .lbl{fill:#14110f;font:600 12px Inter,sans-serif}
#hero-svg .app+text{fill:#fff}
#hero-svg .tiny{fill:#5d6270;font:500 9.5px Inter,sans-serif}
#hero-svg .cap{fill:#fff;font:600 12px Inter,sans-serif;opacity:.9}
#hero-svg .cell{fill:#d6d9e4}
#hero-svg .cell.lead{fill:#1d2bd8}
#hero-svg .cell.new{opacity:.45}
#hero-svg .flow{fill:none;stroke:rgba(255,255,255,.55);stroke-width:2;stroke-dasharray:4 5}
#hero-svg .dot{fill:#ffd84d}

/* top bar */
.bar-top{position:sticky;top:0;z-index:20;background:color-mix(in srgb,var(--bg) 92%,transparent);backdrop-filter:blur(8px);border-bottom:1px solid var(--line)}
.bar-top .wrap{display:flex;flex-wrap:wrap;gap:10px;align-items:center;padding:10px max(5vw,16px)}
.bar-top b{font-family:Spectral,Georgia,serif;font-size:20px;margin-right:auto}
.bar-top input{width:min(320px,100%)}
.bar-top a.home{font-size:14px;text-decoration:none;white-space:nowrap}
#jump{max-width:260px}
.bar-top .views{flex-wrap:nowrap;overflow-x:auto;gap:6px;padding-top:0}
.views span{font-size:14px;color:var(--mute);flex:none;margin-right:4px}
.views button{flex:none;min-height:36px;padding:0 14px;border-radius:20px;font-size:14px}
.views button small{color:var(--mute);margin-left:6px;font-size:12px}
.views button[aria-pressed=true]{background:var(--acc);color:var(--on-acc);border-color:var(--acc)}
.views button[aria-pressed=true] small{color:inherit;opacity:.8}
body.focus .tabs,body.focus .sec-intro,body.focus .soon:not(#empty){display:none}
body.focus .card{margin-bottom:18px}

/* roadmap */
.road{display:grid;grid-template-columns:repeat(auto-fill,minmax(170px,1fr));gap:10px;margin-top:18px;padding:0;list-style:none}
.road li{border:1px solid var(--line);border-radius:12px;padding:12px 14px;font-size:14px;background:var(--bg)}
.road li span{display:block;font-size:12px;color:var(--mute);margin-bottom:2px}
.road li.done{background:var(--acc);color:var(--on-acc);border-color:var(--acc)}
.road li.done span{color:inherit;opacity:.8}
.road li.next{border:2px solid var(--acc)}
.road li.next span{color:var(--acc);font-weight:600}
.head2{display:flex;flex-wrap:wrap;align-items:baseline;justify-content:space-between;gap:8px}
.head2 h2{font-size:clamp(28px,3.4vw,40px)}
.mute{color:var(--mute)}

/* layout */
.cols{display:grid;grid-template-columns:240px minmax(0,1fr);gap:clamp(20px,3vw,44px);align-items:start}
aside{position:sticky;top:84px;max-height:calc(100vh - 100px);overflow-y:auto;font-size:14px}
aside h4{margin:18px 0 6px;font-size:12px;color:var(--mute);font-weight:600}
aside h4:first-child{margin-top:0}
aside a{display:flex;gap:8px;align-items:center;padding:6px 8px;border-radius:8px;color:var(--ink);text-decoration:none}
aside a:hover{background:var(--soft)}
aside a i{flex:none;width:16px;height:16px;border-radius:50%;border:2px solid var(--line)}
aside a.ok i{background:var(--ok);border-color:var(--ok)}
.sec{margin-bottom:56px}
.sec-head{padding-bottom:14px;border-bottom:2px solid var(--ink);margin-bottom:22px}
.sec-head span{color:var(--acc);font-weight:600;font-size:14px}
.sec-head h2{font-size:clamp(30px,3.6vw,44px);margin-top:4px}
.sec-intro{font-size:17px}
.soon{border:2px dashed var(--line);border-radius:16px;padding:24px;color:var(--mute)}

/* topic card */
.card{border:1px solid var(--line);border-radius:18px;margin-bottom:26px;background:var(--bg);overflow:hidden}
.card.ok{border-color:color-mix(in srgb,var(--ok) 55%,var(--line))}
.card-top{display:flex;flex-wrap:wrap;gap:12px;align-items:center;justify-content:space-between;padding:20px 22px 0}
.card-top h3{font-size:clamp(23px,2.6vw,30px)}
.card-top h3 small{display:block;font:600 13px Inter,sans-serif;color:var(--acc);margin-bottom:4px}
.learn{display:inline-flex;align-items:center;gap:8px}
.learn::before{content:"";width:16px;height:16px;border-radius:50%;border:2px solid currentColor}
.card.ok .learn{background:var(--ok-soft);color:var(--ok);border-color:var(--ok)}
.card.ok .learn::before{background:currentColor}
.tabs{display:flex;gap:4px;overflow-x:auto;padding:16px 22px 0;border-bottom:1px solid var(--line)}
.tabs button{flex:none;border:0;border-bottom:3px solid transparent;border-radius:8px 8px 0 0;background:none;color:var(--mute);padding:0 12px}
.tabs button[aria-selected=true]{color:var(--ink);border-bottom-color:var(--acc);font-weight:600}
.tabs button.hit::after{content:"";display:inline-block;width:7px;height:7px;border-radius:50%;background:var(--gold);margin-left:6px;vertical-align:middle}
.pane{padding:6px 22px 22px}
.pane[hidden]{display:none}
.pane>*:first-child{margin-top:16px}
.pane h4{font-size:17px;margin:24px 0 6px}
.pane p,.pane li{max-width:72ch}
.pane.mistakes{background:var(--warn-soft)}
.pane.mistakes li::marker{color:var(--warn)}
.pane.tip{background:var(--gold-soft)}

/* points checklist */
.checks{list-style:none;padding:0;margin:16px 0 0}
.checks li{margin:0 0 8px}
.checks label{display:flex;gap:12px;align-items:flex-start;padding:10px 12px;border-radius:10px;border:1px solid var(--line);cursor:pointer}
.checks input{flex:none;width:20px;height:20px;min-height:0;margin:2px 0 0;accent-color:var(--ok)}
.checks input:checked+span{color:var(--mute);text-decoration:line-through;text-decoration-color:var(--ok)}
.cnt{font-size:14px;color:var(--mute);margin-top:6px}

/* answer */
.tools{display:flex;flex-wrap:wrap;gap:8px;align-items:center;margin-top:16px}
.tools span{font-size:14px;color:var(--mute)}
.ans{position:relative;transition:filter .25s}
.ans.hide{filter:blur(7px);user-select:none}
.ans.hide::after{content:"Say it out loud first, then press Show answer";position:absolute;inset:0;display:grid;place-items:center;font-weight:600;color:var(--ink);filter:none}

/* q&a */
details{border:1px solid var(--line);border-radius:12px;margin-top:10px;background:var(--bg)}
summary{cursor:pointer;padding:12px 16px;font-weight:600;min-height:44px;list-style:none;display:flex;gap:10px}
summary::-webkit-details-marker{display:none}
summary::before{content:"+";color:var(--acc);font-weight:700;width:14px;flex:none}
details[open] summary::before{content:"−"}
details div{padding:0 16px 14px 40px}

/* demos */
.demo{margin-top:16px}
.row{display:flex;flex-wrap:wrap;gap:10px;align-items:end;margin:12px 0}
.row label{display:grid;gap:4px;font-size:14px;color:var(--mute)}
.parts{display:grid;grid-template-columns:repeat(auto-fit,minmax(130px,1fr));gap:10px;margin:14px 0}
.part{border:1px solid var(--line);border-radius:12px;padding:10px;min-height:110px;background:var(--soft)}
.part b{display:block;font-size:13px;margin-bottom:8px}
.chip{display:inline-block;margin:0 6px 6px 0;padding:3px 9px;border-radius:20px;background:var(--bg);border:1px solid var(--line);font-size:13px}
.chip.fresh{background:var(--acc);color:var(--on-acc);border-color:var(--acc);animation:pop .5s}
@keyframes pop{from{transform:scale(.6)}to{transform:scale(1)}}
.note{padding:10px 14px;border-radius:10px;background:var(--acc-soft);font-size:15px}
.small{font-size:13px;color:var(--mute)}
.segs{display:grid;grid-template-columns:repeat(auto-fit,minmax(140px,1fr));gap:10px;margin:14px 0}
.seg{border:1px solid var(--line);border-radius:12px;padding:12px;background:var(--soft);transition:.25s}
.seg b{display:block;font-family:ui-monospace,Menlo,monospace;font-size:14px}
.seg span{font-size:13px;color:var(--mute)}
.seg.on{background:var(--acc);color:var(--on-acc);border-color:var(--acc)}
.seg.on span{color:inherit}
.steps{padding-left:22px}
.steps li{margin-bottom:6px}
.figs{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:10px;margin:14px 0}
.fig{border:1px solid var(--line);border-radius:12px;padding:12px}
.fig span{font-size:13px;color:var(--mute)}
.fig b{display:block;font:600 clamp(22px,3vw,32px)/1.1 Spectral,Georgia,serif}
.fig.warn b{color:var(--warn)}
.track{height:18px;border-radius:9px;background:var(--soft2);overflow:hidden;position:relative}
.track i{position:absolute;inset:0 auto 0 0;background:var(--acc);border-radius:9px}
.track em{position:absolute;inset:0 0 0 auto;background:repeating-linear-gradient(45deg,var(--warn) 0 6px,transparent 6px 12px);opacity:.55}
.msgs{display:flex;flex-wrap:wrap;gap:8px;margin:14px 0}
.msg{border:1px solid var(--line);border-radius:10px;padding:8px 12px;font-size:14px;background:var(--soft);transition:opacity .6s,transform .6s}
.msg small{display:block;color:var(--mute);font-size:12px}
.msg.tomb{border-style:dashed}
.msg.gone{opacity:0;transform:translateY(-10px);text-decoration:line-through}

/* deck */
.deck{background:var(--soft)}
.flip{perspective:1200px;margin:20px 0;cursor:pointer}
.flip-in{position:relative;min-height:240px;transition:transform .5s;transform-style:preserve-3d}
.flip.on .flip-in{transform:rotateY(180deg)}
.face{position:absolute;inset:0;backface-visibility:hidden;border-radius:18px;padding:28px;display:flex;flex-direction:column;justify-content:center;gap:10px;background:var(--bg);border:1px solid var(--line)}
.face small{color:var(--acc);font-weight:600;font-size:13px}
.face p{margin:0;font:600 clamp(20px,2.6vw,28px)/1.25 Spectral,Georgia,serif}
.face.back{transform:rotateY(180deg);background:var(--acc);color:var(--on-acc);border-color:var(--acc)}
.face.back small{color:inherit;opacity:.8}
.face.back p{font:500 18px/1.5 Inter,sans-serif}
.face.back code{background:rgba(255,255,255,.2)}
.deck-ctl{display:flex;flex-wrap:wrap;gap:10px;align-items:center}
.deck-ctl span{margin-left:auto;color:var(--mute);font-size:14px}
#empty{display:none}
footer{font-size:14px;color:var(--mute);border-top:1px solid var(--line)}

@media(max-width:900px){.cols{grid-template-columns:minmax(0,1fr)}aside{display:none}.hero .wrap{grid-template-columns:minmax(0,1fr)}}
@media(max-width:600px){table{font-size:13px}.card-top,.tabs,.pane{padding-left:16px;padding-right:16px}.figs{grid-template-columns:minmax(0,1fr)}.bar-top b{width:100%}#jump,.bar-top input{flex:1}}
@media(prefers-reduced-motion:reduce){*{transition:none!important;animation:none!important;scroll-behavior:auto!important}}
@media print{.bar-top,aside,.tabs,.tools,.deck,.learn{display:none!important}.pane[hidden]{display:block!important}.cols{display:block}.card{break-inside:avoid}}
</style>
</head>
<body>

<header class="hero band">
  <div class="wrap">
    <div>
      <h1>Kafka notes</h1>
      <p>Everything I've learned so far, topic by topic: the plain explanation, what to tell the interviewer, my practised answer, my mistakes, and questions to drill.</p>
      <div class="meter"><div class="bar"><i id="meter-bar" style="width:0"></i></div><small id="meter-txt">0 topics marked as learned</small></div>
      <div class="go"><a href="#learn">Start reading</a><a class="ghost" href="#deck">Revision deck</a></div>
    </div>
    __SVG__
  </div>
</header>

<div class="bar-top">
  <div class="wrap">
    <b>Kafka notes</b>
    <a class="home" href="../">← Java Streams practice</a>
    <input id="q" type="search" placeholder="Search notes, e.g. offset" aria-label="Search notes">
    <select id="jump" aria-label="Jump to topic"><option value="">Jump to topic…</option></select>
  </div>
  <div class="wrap views" id="views" role="toolbar" aria-label="What to show in every topic"><span>Show</span></div>
</div>

<section class="band">
  <div class="wrap">
    <div class="head2"><h2>Learning path</h2><span class="mute" id="road-sum"></span></div>
    <ol class="road" id="road"></ol>
  </div>
</section>

<section class="band" id="learn" style="padding-top:0">
  <div class="wrap cols">
    <aside id="toc"></aside>
    <div id="content"><p id="empty" class="soon">No topic matches that search.</p></div>
  </div>
</section>

<section class="band deck" id="deck">
  <div class="wrap">
    <div class="head2"><h2>Revision deck</h2>
      <select id="deck-f" aria-label="Which questions"><option value="all">All sections</option></select>
    </div>
    <p class="mute">Read the question, answer it out loud, then flip the card. Arrow keys move, space flips.</p>
    <div class="flip" id="flip" tabindex="0" role="button" aria-label="Flip card">
      <div class="flip-in">
        <div class="face"><small id="f-topic"></small><p id="f-q"></p></div>
        <div class="face back"><small>Answer</small><p id="f-a"></p></div>
      </div>
    </div>
    <div class="deck-ctl">
      <button id="d-prev">← Previous</button>
      <button id="d-flip" class="pri">Flip</button>
      <button id="d-next">Next →</button>
      <button id="d-shuf">Shuffle</button>
      <span id="d-count"></span>
    </div>
  </div>
</section>

<footer class="band">
  <div class="wrap">To add or change notes, edit <code>kafka-notes.md</code> and run <code>python3 build-html.py</code> in the same folder. Your ticks and "learned" marks are saved in this browser.</div>
</footer>

<script id="data" type="application/json">__DATA__</script>
<script>
{
const D = JSON.parse(document.getElementById("data").textContent);
const $ = (s, r = document) => r.querySelector(s);
const $$ = (s, r = document) => [...r.querySelectorAll(s)];
const load = (k, d) => { try { return JSON.parse(localStorage.getItem(k)) ?? d; } catch { return d; } };
const save = (k, v) => { try { localStorage.setItem(k, JSON.stringify(v)); } catch {} };
const esc = s => String(s).replace(/[&<>"']/g, c => ({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));

let learned = load("kn-learned", {});
let ticks = load("kn-ticks", {});

const LABEL = {explain:"Explanation", demo:"Try it", points:"Key points", answer:"Interview answer",
  mistakes:"My mistakes", questions:"My questions", likely:"Practice Q&A", tip:"Tip"};
const ORDER = ["explain","demo","points","answer","mistakes","questions","likely","tip"];
const DEMOS = {"2.2":"hash", "2.3":"lag", "2.4":"segment", "2.5":"compact"};
const topics = D.sections.flatMap(s => s.topics.map(t => ({...t, sec: s.num})));

/* ---------- roadmap ---------- */
$("#road").innerHTML = D.progress.map(p => {
  const st = p.status.toLowerCase();
  const cls = st === "done" ? "done" : st === "next" ? "next" : "";
  return `<li class="${cls}"><span>Section ${p.num}${st ? " · " + esc(p.status) : ""}</span>${esc(p.name)}</li>`;
}).join("");
const doneN = D.progress.filter(p => p.status.toLowerCase() === "done").length;
$("#road-sum").textContent = `${doneN} of ${D.progress.length} sections covered`;

/* ---------- topic cards ---------- */
function paneHTML(t, p) {
  if (p.kind === "points") {
    const items = p.items.map((it, i) => {
      const id = `ck-${t.id}-${i}`;
      return `<li><label for="${id}"><input type="checkbox" id="${id}" ${ticks[id] ? "checked" : ""}><span>${it}</span></label></li>`;
    }).join("");
    return `<p class="cnt">Tick each point once you can say it without looking.</p><ul class="checks">${items}</ul>`;
  }
  if (p.kind === "answer") {
    const words = p.html.replace(/<[^>]+>/g, " ").split(/\s+/).filter(Boolean).length;
    const secs = Math.round(words / 140 * 60 / 5) * 5;
    return `<div class="tools"><button data-act="hide">Practise: hide answer</button><button data-act="speak">Read aloud</button><span>About ${secs} seconds to say</span></div><div class="ans">${p.html}</div>`;
  }
  if (p.kind === "likely") {
    return p.cards.map(c => `<details><summary>${c.q}</summary><div>${c.a}</div></details>`).join("");
  }
  if (p.kind === "demo") return DEMO_HTML[p.demo];
  return p.html;
}

function cardHTML(t) {
  const parts = [...t.parts];
  if (DEMOS[t.num]) parts.push({kind: "demo", demo: DEMOS[t.num]});
  parts.sort((a, b) => ORDER.indexOf(a.kind) - ORDER.indexOf(b.kind));
  const tabs = parts.map((p, i) =>
    `<button role="tab" id="tab-${t.id}-${i}" aria-selected="${i === 0}" data-tab="${i}">${LABEL[p.kind]}</button>`).join("");
  const panes = parts.map((p, i) =>
    `<div class="pane ${p.kind}" role="tabpanel" data-i="${i}" data-kind="${p.kind}" ${i ? "hidden" : ""}>${paneHTML(t, p)}</div>`).join("");
  return `<article class="card ${learned[t.id] ? "ok" : ""}" id="${t.id}">
    <div class="card-top"><h3><small>Topic ${t.num}</small>${esc(t.title)}</h3>
    <button class="learn" data-learn="${t.id}">${learned[t.id] ? "Learned" : "Mark as learned"}</button></div>
    ${parts.length > 1 ? `<div class="tabs" role="tablist">${tabs}</div>` : ""}${panes}</article>`;
}

$("#content").insertAdjacentHTML("beforeend", D.sections.map(s => `
  <section class="sec" data-sec="${s.num}">
    <div class="sec-head"><span>Section ${s.num}</span><h2>${esc(s.title)}</h2></div>
    ${s.intro ? `<div class="sec-intro">${s.intro}</div>` : ""}
    ${s.topics.length ? s.topics.map(cardHTML).join("") : `<div class="soon">Not covered yet. It will appear here once we go through it.</div>`}
  </section>`).join(""));

$("#toc").innerHTML = D.sections.map(s =>
  `<h4>Section ${s.num} · ${esc(s.title)}</h4>` +
  s.topics.map(t => `<a href="#${t.id}" data-toc="${t.id}" class="${learned[t.id] ? "ok" : ""}"><i></i>${t.num} ${esc(t.title)}</a>`).join("")
).join("");

$("#jump").insertAdjacentHTML("beforeend", topics.map(t => `<option value="${t.id}">${t.num} ${esc(t.title)}</option>`).join(""));
$("#jump").addEventListener("change", e => { if (e.target.value) location.hash = e.target.value; e.target.value = ""; });

function meter() {
  const n = topics.filter(t => learned[t.id]).length;
  $("#meter-bar").style.width = (topics.length ? n / topics.length * 100 : 0) + "%";
  $("#meter-txt").textContent = `${n} of ${topics.length} topics marked as learned`;
}
meter();

/* ---------- clicks ---------- */
document.addEventListener("click", e => {
  const tab = e.target.closest("[data-tab]");
  if (tab) {
    const card = tab.closest(".card");
    $$("[data-tab]", card).forEach(b => b.setAttribute("aria-selected", b === tab));
    $$(".pane", card).forEach(p => p.hidden = p.dataset.i !== tab.dataset.tab);
    return;
  }
  const lb = e.target.closest("[data-learn]");
  if (lb) {
    const id = lb.dataset.learn;
    learned[id] = !learned[id];
    save("kn-learned", learned);
    lb.closest(".card").classList.toggle("ok", learned[id]);
    lb.textContent = learned[id] ? "Learned" : "Mark as learned";
    $(`[data-toc="${id}"]`).classList.toggle("ok", learned[id]);
    meter();
    return;
  }
  const act = e.target.closest("[data-act]");
  if (act) {
    const ans = $(".ans", act.closest(".pane"));
    if (act.dataset.act === "hide") {
      const h = ans.classList.toggle("hide");
      act.textContent = h ? "Show answer" : "Practise: hide answer";
    } else if ("speechSynthesis" in window) {
      if (speechSynthesis.speaking) { speechSynthesis.cancel(); act.textContent = "Read aloud"; return; }
      const u = new SpeechSynthesisUtterance(ans.textContent);
      u.rate = 0.95;
      u.onend = () => act.textContent = "Read aloud";
      speechSynthesis.speak(u);
      act.textContent = "Stop reading";
    }
  }
});
document.addEventListener("change", e => {
  if (e.target.matches(".checks input")) {
    ticks[e.target.id] = e.target.checked;
    save("kn-ticks", ticks);
  }
});

/* ---------- view filter + search ---------- */
const VIEWS = [["all","Everything"],["answer","Interview answers"],["points","Key points"],["mistakes","My mistakes"],
  ["questions","My questions"],["likely","Practice Q&A"],["explain","Explanations"]];
const cards = $$(".card").map(c => ({el: c, text: c.textContent.toLowerCase(), panes: $$(".pane", c)}));
let view = load("kn-view", "all");
if (!VIEWS.some(v => v[0] === view)) view = "all";
$("#views").insertAdjacentHTML("beforeend", VIEWS.map(([k, label]) => {
  const n = k === "all" ? cards.length : cards.filter(c => c.panes.some(p => p.dataset.kind === k)).length;
  return `<button type="button" data-view="${k}" aria-pressed="${k === view}">${label}<small>${n}</small></button>`;
}).join(""));

function showTab(card) {
  const sel = $('[data-tab][aria-selected="true"]', card.el);
  card.panes.forEach(p => p.hidden = sel ? p.dataset.i !== sel.dataset.tab : p.dataset.i !== "0");
}

function applyFilters() {
  const q = $("#q").value.trim().toLowerCase();
  document.body.classList.toggle("focus", view !== "all");
  let shown = 0;
  cards.forEach(c => {
    const pane = view === "all" ? null : c.panes.find(p => p.dataset.kind === view);
    const has = view === "all" || !!pane;
    const text = pane ? pane.textContent.toLowerCase() : c.text;
    const hit = has && (!q || text.includes(q));
    c.el.style.display = hit ? "" : "none";
    if (hit) shown++;
    if (view === "all") showTab(c);
    else c.panes.forEach(p => p.hidden = p !== pane);
    c.panes.forEach(p => {
      const b = $(`[data-tab="${p.dataset.i}"]`, c.el);
      if (b) b.classList.toggle("hit", !!q && p.textContent.toLowerCase().includes(q));
    });
  });
  $$(".sec").forEach(s => {
    const any = $$(".card", s).some(c => c.style.display !== "none");
    s.style.display = (!q && view === "all") || any ? "" : "none";
  });
  const label = VIEWS.find(v => v[0] === view)[1].toLowerCase();
  $("#empty").textContent = q
    ? `No topic matches "${$("#q").value.trim()}"${view === "all" ? "" : " in " + label}.`
    : `No topics have ${label} yet.`;
  $("#empty").style.display = shown ? "none" : "block";
}

$("#views").addEventListener("click", e => {
  const b = e.target.closest("[data-view]");
  if (!b) return;
  view = b.dataset.view;
  save("kn-view", view);
  $$("[data-view]").forEach(x => x.setAttribute("aria-pressed", x === b));
  applyFilters();
  $("#learn").scrollIntoView({behavior: matchMedia("(prefers-reduced-motion: reduce)").matches ? "auto" : "smooth"});
});
$("#q").addEventListener("input", applyFilters);
applyFilters();

/* ---------- revision deck ---------- */
const deckAll = topics.flatMap(t => t.parts.filter(p => p.kind === "likely")
  .flatMap(p => p.cards.map(c => ({...c, sec: t.sec, label: `${t.num} ${t.title}`}))));
$("#deck-f").insertAdjacentHTML("beforeend",
  D.sections.filter(s => deckAll.some(c => c.sec === s.num))
    .map(s => `<option value="${s.num}">Section ${s.num}: ${esc(s.title)}</option>`).join(""));
let deck = [...deckAll], di = 0;
function showCard() {
  $("#flip").classList.remove("on");
  const c = deck[di];
  $("#f-topic").textContent = c ? c.label : "";
  $("#f-q").innerHTML = c ? c.q : "No questions yet.";
  $("#f-a").innerHTML = c ? c.a : "";
  $("#d-count").textContent = deck.length ? `Card ${di + 1} of ${deck.length}` : "";
}
const step = n => { if (deck.length) { di = (di + n + deck.length) % deck.length; showCard(); } };
const flip = () => $("#flip").classList.toggle("on");
$("#d-prev").onclick = () => step(-1);
$("#d-next").onclick = () => step(1);
$("#d-flip").onclick = flip;
$("#flip").onclick = flip;
$("#d-shuf").onclick = () => {
  for (let i = deck.length - 1; i > 0; i--) { const j = Math.floor(Math.random() * (i + 1)); [deck[i], deck[j]] = [deck[j], deck[i]]; }
  di = 0; showCard();
};
$("#deck-f").onchange = e => {
  deck = e.target.value === "all" ? [...deckAll] : deckAll.filter(c => String(c.sec) === e.target.value);
  di = 0; showCard();
};
$("#flip").addEventListener("keydown", e => {
  if (e.key === " " || e.key === "Enter") { e.preventDefault(); flip(); }
  if (e.key === "ArrowRight") step(1);
  if (e.key === "ArrowLeft") step(-1);
});
showCard();

/* ---------- demos ---------- */
function initHash(root) {
  const sent = ["customer-42", "customer-77", "order-123", "user-9"];
  let last = "";
  const hash = (k, n) => { let h = 0; for (const ch of k) h = (h * 31 + ch.charCodeAt(0)) | 0; return Math.abs(h) % n; };
  const draw = (moved) => {
    const n = +$("#h-n", root).value;
    $("#h-p", root).innerHTML = Array.from({length: n}, (_, i) =>
      `<div class="part"><b>Partition ${i}</b>${sent.filter(k => hash(k, n) === i)
        .map(k => `<span class="chip ${k === last ? "fresh" : ""}">${esc(k)}</span>`).join("")}</div>`).join("");
    $("#h-msg", root).textContent = moved
      ? `With ${n} partitions, some keys now land in a different partition. That's why adding partitions breaks ordering for existing keys.`
      : last ? `"${last}" went to partition ${hash(last, n)}. Send it again: it lands in the same place every time.` : "";
  };
  $("#h-send", root).onclick = () => {
    const k = $("#h-k", root).value.trim();
    if (!k) return;
    if (!sent.includes(k)) sent.push(k);
    last = k; draw(false);
  };
  $("#h-n", root).onchange = () => { last = ""; draw(true); };
  draw(false);
}

function initLag(root) {
  let end = 120, com = 100, timer = null;
  const draw = () => {
    const lag = Math.max(0, Math.round(end - com));
    $("#l-end", root).textContent = Math.round(end).toLocaleString();
    $("#l-com", root).textContent = Math.round(com).toLocaleString();
    $("#l-lag", root).textContent = lag.toLocaleString();
    $("#l-lagbox", root).classList.toggle("warn", lag > 50);
    $("#l-bar", root).style.width = (com / Math.max(end, 1) * 100) + "%";
    $("#l-gap", root).style.width = ((end - com) / Math.max(end, 1) * 100) + "%";
    const p = +$("#l-p", root).value, c = +$("#l-c", root).value;
    $("#l-msg", root).textContent = p > c
      ? "Messages arrive faster than the consumer handles them, so lag keeps growing. Add consumers (and enough partitions) or speed up processing."
      : lag > 5 ? "The consumer is faster than the producer, so it's catching up." : "Lag is near zero: the consumer is keeping up.";
  };
  const tick = () => {
    end += +$("#l-p", root).value / 5;
    com = Math.min(end, com + +$("#l-c", root).value / 5);
    draw();
  };
  $("#l-play", root).onclick = e => {
    if (timer) { clearInterval(timer); timer = null; e.target.textContent = "Play"; }
    else { timer = setInterval(tick, 200); e.target.textContent = "Pause"; }
  };
  $("#l-reset", root).onclick = () => { end = 120; com = 100; draw(); };
  $$("input[type=range]", root).forEach(r => r.oninput = () => {
    $(`#${r.id}-v`, root).textContent = r.value; draw();
  });
  draw();
}

function initSeg(root) {
  const segs = [0, 5000, 10000, 15000], LAST = 17999;
  $("#s-row", root).innerHTML = segs.map((b, i) => {
    const to = i < segs.length - 1 ? segs[i + 1] - 1 : LAST;
    return `<div class="seg" data-b="${b}"><b>${b}.log</b><span>offsets ${b.toLocaleString()} – ${to.toLocaleString()}${i === segs.length - 1 ? " · active" : ""}</span></div>`;
  }).join("");
  const find = () => {
    const off = parseInt($("#s-off", root).value, 10);
    $$(".seg", root).forEach(s => s.classList.remove("on"));
    if (isNaN(off) || off < 0) { $("#s-steps", root).innerHTML = "<li>Type an offset of 0 or more.</li>"; return; }
    if (off > LAST) { $("#s-steps", root).innerHTML = `<li>Offset ${off.toLocaleString()} hasn't been written yet. The log ends at ${LAST.toLocaleString()}.</li>`; return; }
    const base = segs.filter(b => b <= off).pop();
    const entry = Math.floor(off / 1000) * 1000;
    const byte = (entry - base) / 1000 * 210000;
    $(`.seg[data-b="${base}"]`, root).classList.add("on");
    $("#s-steps", root).innerHTML = `
      <li><b>File names:</b> the biggest start offset that is ≤ ${off.toLocaleString()} is ${base.toLocaleString()}, so the message is in <code>${base}.log</code>.</li>
      <li><b>Index:</b> <code>${base}.index</code> says offset ${entry.toLocaleString()} starts at byte ${byte.toLocaleString()}, so the broker jumps there.</li>
      <li><b>Read forward</b> ${off - entry} message${off - entry === 1 ? "" : "s"} to reach offset ${off.toLocaleString()}, then send it and the messages after it.</li>`;
  };
  $("#s-go", root).onclick = find;
  $("#s-off", root).addEventListener("keydown", e => { if (e.key === "Enter") find(); });
  find();
}

function initCompact(root) {
  const start = [["user-1","Delhi"],["user-2","Mumbai"],["user-1","Pune"],["user-3","Goa"],["user-1","Hyderabad"]];
  let msgs, next;
  const reset = () => { msgs = start.map(([k, v], i) => ({o: i, k, v})); next = msgs.length; draw(); $("#c-msg", root).textContent = ""; };
  const draw = (gone = new Set()) => {
    $("#c-list", root).innerHTML = msgs.map(m =>
      `<div class="msg ${m.v === null ? "tomb" : ""} ${gone.has(m.o) ? "gone" : ""}"><small>offset ${m.o}</small><b>${esc(m.k)}</b>: ${m.v === null ? "null (tombstone)" : esc(m.v)}</div>`).join("");
  };
  $("#c-add", root).onclick = () => {
    const v = $("#c-v", root).value.trim() || "Chennai";
    msgs.push({o: next++, k: $("#c-k", root).value, v}); draw();
  };
  $("#c-del", root).onclick = () => { msgs.push({o: next++, k: $("#c-k", root).value, v: null}); draw(); };
  $("#c-run", root).onclick = () => {
    const lastIdx = new Map();
    msgs.forEach((m, i) => lastIdx.set(m.k, i));
    const gone = new Set(msgs.filter((m, i) => lastIdx.get(m.k) !== i).map(m => m.o));
    if (!gone.size) { $("#c-msg", root).textContent = "Nothing to remove: every key already has only its latest message."; return; }
    draw(gone);
    setTimeout(() => {
      msgs = msgs.filter(m => !gone.has(m.o)); draw();
      const t = msgs.some(m => m.v === null);
      $("#c-msg", root).textContent = `Removed ${gone.size} older message${gone.size === 1 ? "" : "s"}. Offsets didn't change, so there are gaps now.` +
        (t ? " A tombstone stays for a while (delete.retention.ms) so consumers see the delete, then it's removed too." : "");
    }, 700);
  };
  $("#c-reset", root).onclick = reset;
  reset();
}

const INIT = {hash: initHash, lag: initLag, segment: initSeg, compact: initCompact};
$$("[data-demo]").forEach(d => INIT[d.dataset.demo](d));

if (matchMedia("(prefers-reduced-motion: reduce)").matches) $("#hero-svg").pauseAnimations?.();
}
</script>
<script>
// Demo markup, kept separate from the logic above.
</script>
</body>
</html>
"""

DEMO_HTML = {
    "hash": """<div class="demo" data-demo="hash">
<p>Type a message key and send it. Kafka hashes the key, so the same key always lands in the same partition. Then change the number of partitions and watch keys move.</p>
<div class="row"><label for="h-k">Key<input id="h-k" value="customer-42"></label>
<label for="h-n">Partitions<select id="h-n"><option>3</option><option>4</option><option>6</option></select></label>
<button id="h-send" class="pri">Send message</button></div>
<div class="parts" id="h-p"></div>
<p class="note" id="h-msg"></p>
<p class="small">Kafka's real partitioner uses the murmur2 hash. This demo uses a simpler hash, but the idea is the same.</p></div>""",
    "lag": """<div class="demo" data-demo="lag">
<p>A producer writes, a consumer reads and commits. Lag is the log-end offset minus the committed offset. Change the speeds and press Play.</p>
<div class="row"><label for="l-p">Producer: <span id="l-p-v">20</span> msgs/s<input type="range" id="l-p" min="0" max="50" value="20"></label>
<label for="l-c">Consumer: <span id="l-c-v">25</span> msgs/s<input type="range" id="l-c" min="0" max="50" value="25"></label>
<button id="l-play" class="pri">Play</button><button id="l-reset">Reset</button></div>
<div class="figs"><div class="fig"><span>Log-end offset</span><b id="l-end"></b></div>
<div class="fig"><span>Committed offset</span><b id="l-com"></b></div>
<div class="fig" id="l-lagbox"><span>Consumer lag</span><b id="l-lag"></b></div></div>
<div class="track"><i id="l-bar"></i><em id="l-gap"></em></div>
<p class="note" id="l-msg" style="margin-top:14px"></p></div>""",
    "segment": """<div class="demo" data-demo="segment">
<p>Partition <code>orders-0</code> holds offsets 0 to 17,999 in four segment files. Ask for an offset and watch how the broker finds it.</p>
<div class="row"><label for="s-off">Offset to read<input id="s-off" type="number" min="0" value="7200"></label>
<button id="s-go" class="pri">Find it</button></div>
<div class="segs" id="s-row"></div>
<ol class="steps" id="s-steps"></ol>
<p class="small">In this demo the index has an entry every 1,000 offsets. Real indexes add one every few KB of data.</p></div>""",
    "compact": """<div class="demo" data-demo="compact">
<p>A compacted topic keeps the latest message for each key. Add messages or a tombstone, then run compaction.</p>
<div class="row"><label for="c-k">Key<select id="c-k"><option>user-1</option><option>user-2</option><option>user-3</option><option>user-4</option></select></label>
<label for="c-v">Value<input id="c-v" value="Chennai"></label>
<button id="c-add">Add message</button><button id="c-del">Add tombstone</button>
<button id="c-run" class="pri">Run compaction</button><button id="c-reset">Reset</button></div>
<div class="msgs" id="c-list"></div>
<p class="note" id="c-msg"></p></div>""",
}

progress, sections = parse(SRC.read_text(encoding="utf-8"))
data = json.dumps({"progress": progress, "sections": sections}, ensure_ascii=False).replace("</", "<\\/")
demo_js = "const DEMO_HTML = " + json.dumps(DEMO_HTML, ensure_ascii=False).replace("</", "<\\/") + ";"
page = (
    TEMPLATE.replace("__SVG__", hero_svg())
    .replace("__DATA__", data)
    .replace("{\nconst D = JSON.parse", "{\n" + demo_js + "\nconst D = JSON.parse", 1)
    .replace("<script>\n// Demo markup, kept separate from the logic above.\n</script>\n", "")
)
OUT.write_text(page, encoding="utf-8")
n_topics = sum(len(s["topics"]) for s in sections)
n_cards = sum(len(p.get("cards", [])) for s in sections for t in s["topics"] for p in t["parts"])
print(f"Wrote {OUT}: {len(sections)} sections, {n_topics} topics, {n_cards} revision cards")
