#!/usr/bin/env python3
"""The functions that ClickBench calls and the training does not. missing.py LINK TPCH HITS"""
import importlib.util, os, pathlib, struct, subprocess, sys, tempfile, collections
here = pathlib.Path(__file__).resolve().parent; root = here.parent.parent
sys.path[:0] = [str(here), str(here.parent)]
import paired, workloads
spec = importlib.util.spec_from_file_location("order", root / "packaging/order-code/order-code.py"); order = importlib.util.module_from_spec(spec); spec.loader.exec_module(order)
inputs, tpch, hits = (pathlib.Path(p).resolve() for p in sys.argv[1:4])
work = pathlib.Path("work").resolve(); work.mkdir(exist_ok=True); image = work / "lakeserve"
order.link(inputs, image); known = order.functions(image); keys = list(known)
trained = set(order.called(image, known, tpch, work))
sel = [x.strip().rstrip(";") for x in workloads.clickbench() if x.strip()]
for f in ("extract(minute FROM {})", "DATE_TRUNC('minute', {})"): sel = [q.replace(f.format("EventTime"), f.format("CAST(EventTime AS TIMESTAMP)")) for q in sel]
prefix = open(here / "hits_columns.txt").read().format(data=hits) + "\n"
seen = work / "seen2"; server = work / "server2"
server.write_text((work / "server").read_text().replace(f"CALLS_SEEN={work / 'seen'}", f"CALLS_SEEN={seen}")); server.chmod(0o755)
new = []; have = set(trained)
with tempfile.TemporaryDirectory() as home:
    # paired copies nothing here: the script starts the image
    s = paired.Server("x", str(server), home, 27400)
    def state():
        return {keys[i] for i, p in enumerate(struct.unpack(f"{len(keys)}I", seen.read_bytes())) if p}
    for q, sql in enumerate(sel):
        s.ask(prefix + sql); now = state() - have; have |= now
        new += [(a, q) for a in now]; print(f"q{q}: {len(now)} more functions, {sum(known[a][1] for a in now) / 1e3:.0f} KB")
    s.process.terminate(); s.process.wait(60)
print(f"trained {len(trained)} functions, {sum(known[a][1] for a in trained)/1e6:.1f} MB; missing {len(new)}, {sum(known[a][1] for a, _ in new)/1e6:.2f} MB")
names = "\n".join(known[a][0][0] for a, _ in new)
clear = subprocess.run(["c++filt"], input=names, capture_output=True, text=True).stdout.splitlines()
for (a, q), n in sorted(zip(new, clear), key=lambda x: -known[x[0][0]][1]): print(f"{known[a][1]:7} q{q:<2} {n[:200]}")
