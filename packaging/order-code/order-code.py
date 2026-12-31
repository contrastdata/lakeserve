#!/usr/bin/env python3
"""Links a release again, with the functions that usual queries call next to each other.

Usage: order-code.py LINK DATA OUT   (from the repository root; LLD names the linker)

LINK is the directory that the linker saved the inputs of a release in (`ld.lld --reproduce`,
unpacked), DATA the directory of TPC-H tables that train.py reads, and OUT the executable to write.

Most of a release's code runs in no usual query: unused variants of generic functions, commands and
formats that few use. After a reboot or a deployment, reading all of it from the disk is most of the
time that a server takes to start. So the first link here is one with symbols, a workload (train.py)
runs on it with a breakpoint in every function (calls.c), and the second link has the functions that
were called first of all, in the order of their first calls, between two functions by which the
server finds them (crates/lakeserve/src/os.rs): it is ready once it has read that part.
"""

import os
import pathlib
import struct
import subprocess
import sys

HERE = pathlib.Path(__file__).resolve().parent
BEGINS, ENDS = "lakeserve_ordered_code_begins", "lakeserve_ordered_code_ends"


def link(inputs, out, order=None):
    """The release's own link; without an order, one that keeps the symbols."""
    response = (inputs / "response.txt").read_text().splitlines()
    if "--strip-all" not in response:
        sys.exit("expected the link of a stripped executable")
    if order is None:
        response = [option for option in response if option != "--strip-all"]
    else:
        response += [f"--symbol-ordering-file={os.path.relpath(order, inputs)}", "--no-warn-symbol-ordering"]
    path = inputs / "order-code.txt"
    path.write_text("\n".join(response) + "\n")
    # The last output wins over the one in the response file.
    lld = [os.environ.get("LLD", "lld"), "-flavor", "gnu"]
    subprocess.run([*lld, f"@{path.name}", "-o", out.resolve()], cwd=inputs, check=True)


def functions(image):
    """The functions of an executable: the names and the size of each address."""
    found = {}
    table = subprocess.check_output(["readelf", "-sW", image], text=True)
    for line in table.splitlines():
        fields = line.split(maxsplit=7)
        if len(fields) == 8 and fields[3] == "FUNC" and fields[6].isdigit():
            size = int(fields[2], 0)
            if size:
                names, largest = found.setdefault(int(fields[1], 16), ([], 0))
                names.append(fields[7])
                found[int(fields[1], 16)] = names, max(size, largest)
    return dict(sorted(found.items()))


def called(image, known, data, work):
    """The addresses of the functions that the workload calls, in the order of their first calls."""
    library, wanted, seen = work / "calls.so", work / "functions", work / "seen"
    subprocess.run(["cc", "-O2", "-shared", "-fPIC", "-o", library, HERE / "calls.c"], check=True)
    wanted.write_bytes(struct.pack(f"{len(known)}Q", *known))
    seen.unlink(missing_ok=True)
    # Only the server gets the library, and not the shell or this Python.
    server = work / "server"
    server.write_text(f"#!/bin/sh\nLD_PRELOAD={library} CALLS_FUNCTIONS={wanted} CALLS_SEEN={seen} exec {image} \"$@\"\n")
    server.chmod(0o755)
    subprocess.run([sys.executable, HERE / "train.py", server, data], check=True)
    places = struct.unpack(f"{len(known)}I", seen.read_bytes())
    return [address for place, address in sorted(zip(places, known)) if place]


def main():
    inputs, data, out = (pathlib.Path(p).resolve() for p in sys.argv[1:4])
    work = inputs.parent / "order-code"
    work.mkdir(exist_ok=True)
    image = work / "lakeserve"
    link(inputs, image)
    known = functions(image)
    marks = [address for address, (names, _) in known.items() if BEGINS in names or ENDS in names]
    if len(marks) != 2:
        sys.exit(f"expected {BEGINS} and {ENDS} in the executable")
    first = [address for address in called(image, known, data, work) if address not in marks]
    size = sum(known[address][1] for address in first)
    total = sum(size for _, size in known.values())
    print(f"{len(first)} of {len(known)} functions called, {size / 1e6:.1f} of {total / 1e6:.1f} MB")
    if size < 5e6:
        sys.exit("the workload called too little")
    order = work / "order"
    names = [name for address in first for name in known[address][0]]
    order.write_text("\n".join([BEGINS, *names, ENDS]) + "\n")
    link(inputs, out, order)
    print(f"{out}: {out.stat().st_size / 1e6:.1f} MB")


if __name__ == "__main__":
    main()
