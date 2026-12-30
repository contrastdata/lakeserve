# Functions: CPU time per row

A function that compiles its pattern for every row, or builds a document to read one field of it,
hides in a query that also scans and joins. This runs about 180 functions one at a time over the
columns of an Iceberg table, as queries call them, and compares binaries:

```
run.py --binary base=PATH --binary cand=PATH --dir DIR [--only REGEX] [--passes 5]
```

`setup.sql` makes the table the first time, of 400,000 rows, in `DIR`. `functions.json` lists the
functions by group; add a line for a function that you write or change. Each run is a process of
its own pinned to one core, `--workers` of them at a time, in alternating order of the binaries.

It prints the CPU nanoseconds per row above those of a query that only reads the same column, from
the quickest pass, and the ratio of the last binary to the first. For the window functions of the
group `window`, that query is `row_number()` over the same partitions and order, so that the time is
that of the function and its frames, without the sort. `clear` marks a function whose
passes do not overlap; run anything else again before you believe it. The script fails if the
answers of the binaries differ. With one binary it lists the costliest functions, which is where to
look for the next thing to improve. Other load on the host spoils the times: take the host's
benchmark lock.
