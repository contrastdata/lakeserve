#!/usr/bin/env python3
"""The pages of code outside of the ordered part that the start and ClickBench run. outside.py LINK TPCH HITS"""
import bisect, importlib.util, os, pathlib, subprocess, sys, tempfile
here = pathlib.Path(__file__).resolve().parent; root = here.parent.parent
sys.path[:0] = [str(here), str(here.parent)]
import paired, workloads
spec = importlib.util.spec_from_file_location("order", root / "packaging/order-code/order-code.py"); order = importlib.util.module_from_spec(spec); spec.loader.exec_module(order)
inputs, tpch, hits = (pathlib.Path(p).resolve() for p in sys.argv[1:4])
work = pathlib.Path("work").resolve(); work.mkdir(exist_ok=True)
subprocess.run([sys.executable, root / "packaging/order-code/order-code.py", inputs, tpch, work / "stripped"], check=True)
# The same link once more, with symbols.
o = inputs.parent / "order-code" / "order"; image = work / "lakeserve"
response = [x for x in (inputs / "response.txt").read_text().splitlines() if x != "--strip-all"]
(inputs / "sym.txt").write_text("\n".join(response + [f"--symbol-ordering-file={os.path.relpath(o, inputs)}", "--no-warn-symbol-ordering"]) + "\n")
subprocess.run([os.environ.get("LLD", "lld"), "-flavor", "gnu", "@sym.txt", "-o", image], cwd=inputs, check=True)
syms = []
for line in subprocess.check_output(["readelf", "-sW", image], text=True).splitlines():
    f = line.split(maxsplit=7)
    if len(f) == 8 and f[6].isdigit() and f[3] in ("FUNC", "NOTYPE") and int(f[1], 16): syms.append((int(f[1], 16), int(f[2], 0), f[3], f[7]))
syms.sort(); starts = [s[0] for s in syms]
begins = next(s[0] for s in syms if s[3] == order.BEGINS); ends = next(s[0] for s in syms if s[3] == order.ENDS)
text = next(l.split() for l in subprocess.check_output(["readelf", "-lW", image], text=True).splitlines() if "R E" in l)
base = int(text[2], 16) & ~4095
print("sections:"); print("\n".join(l for l in subprocess.check_output(["readelf", "-SW", image], text=True).splitlines() if "AX" in l))
print(f"code from {base:x}, ordered {begins:x}..{ends:x}, {(ends - begins) / 1e6:.1f} MB; symbols {len(syms)}")
subprocess.run(["cc", "-O2", "-shared", "-fPIC", "-o", work / "codepages.so", here / "codepages.c"], check=True)
sel = [x.strip().rstrip(";") for x in workloads.clickbench() if x.strip()]
for f in ("extract(minute FROM {})", "DATE_TRUNC('minute', {})"): sel = [q.replace(f.format("EventTime"), f.format("CAST(EventTime AS TIMESTAMP)")) for q in sel]
prefix = open(here / "hits_columns.txt").read().format(data=hits) + "\n"
pages = work / "pages"; server = work / "server"
server.write_text(f"#!/bin/sh\nLD_PRELOAD={work / 'codepages.so'} CODEPAGES={pages} exec {image} \"$@\"\n"); server.chmod(0o755)
have = set()
def outside(name):
    b = pages.read_bytes(); now = {i for i, v in enumerate(b) if v} - have; have.update(now)
    out = sorted(p for p in now if not begins // 4096 <= base // 4096 + p <= ends // 4096)
    print(f"{name}: {len(now)} more pages, {len(out)} outside of the ordered part")
    return out
with tempfile.TemporaryDirectory() as home:
    s = paired.Server("x", str(server), home, 27400); found = [("start", outside("start"))]
    for q in [0, 6, 2, 7, 41, *range(43)]:
        s.ask(prefix + sel[q]); found.append((f"q{q}", outside(f"q{q}")))
    s.process.terminate(); s.process.wait(60)
names = []
for q, out in found:
    for p in out:
        a = base + p * 4096
        inside = [s for s in syms[max(0, bisect.bisect_right(starts, a) - 1):bisect.bisect_left(starts, a + 4096)]]
        names.append(f"{q:6} {a:x} {len(inside)}: " + " | ".join(f"{t[0]}{n}+{size}" for _, size, t, n in inside[:9]))
print(subprocess.run(["c++filt"], input="\n".join(names), capture_output=True, text=True).stdout)
