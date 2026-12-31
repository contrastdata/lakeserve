# Make the branch `ForVic/spark-gaps` of contrastdata/lakeserve compile, pass its tests and agree with Spark

The workspace is on that branch. On top of main 2b1e8c92 it has one "WIP <topic>" commit for each of sixteen topics:
casts, views, pipes, vars, common, variants, units, subqueries, stars, temporal, strings, named, lambdas, lateral,
pivot, json (and one "pipes:" commit). Each becomes a pull request of its own later. casts, views, pipes and vars passed
their tests before. common, variants, units, subqueries and the test modules
`crates/lakeserve-session/src/tests/{star_arguments,dates_and_numbers,string_function_arguments,named_arguments,constant_lambdas,lateral_views,pivots_after_aliases,text_of_structs,variant_casts,interval_units}.rs`
were written without a compiler. The rows that those test modules expect are Spark 4.1.1's answers, so where one differs
the code is wrong, not the test (unless the difference is only one of how a value is shown).

The last commit, "scratch", holds this file and `.scratch/compare.tar.xz`. Never change or include it.

The VM is yours alone: use `-j7`. Setup: the packages in `.github/workflows/check.yml` (on a dnf system: clang lld cmake
gcc gcc-c++ protobuf-compiler protobuf-devel xz, or the closest names), Rust 1.99.0 from `rust-toolchain.toml`, nightly rustfmt.
Before you commit anything: `git config user.name ForVic; git config user.email 64456855+ForVic@users.noreply.github.com`.
The disk has 64 GB: no debug info (as in CI), one target directory, and delete finished test executables of your own when
it runs low. Run what is independent at the same time.

Steps, in one go, without questions:

1. `cargo check --locked -j7 --workspace --all-targets --keep-going`. Fix the errors with the smallest change that keeps
   what the code means. Do not remove a feature, a test or a check to get it to compile. If a dependency was dropped from a
   Cargo.toml, fix Cargo.lock too. Repeat until it is clean. Then `cargo clippy ... -- -D warnings` and
   `cargo +nightly fmt --all`.
2. Tests with `--no-fail-fast`, `--lib`, crate by crate: lakeserve-sql-parser (also `--test syntax`), lakeserve-sql-analyzer,
   lakeserve-common, lakeserve-common-datafusion, lakeserve-catalog, lakeserve-function, lakeserve-plan,
   lakeserve-physical-plan, lakeserve-logical-optimizer, lakeserve-distributed, lakeserve-session, lakeserve-pgwire,
   lakeserve-spark-connect. Gold data: rerun with `LAKESERVE_UPDATE_GOLD_DATA=1`, read the difference, and list each changed
   answer that is not simply a newly accepted statement, a new field or a new keyword in a list of expected tokens.
   `reviewed_functions.txt` in lakeserve-session/src/tests lists every function: update it if a function was added.
   For each failure find the cause and fix it at the place where it belongs (a rule or a shared function), not with a
   special case for the test. Leave what would take more than about 20 minutes and report it with the
   assertion's text.
3. Compare with Spark. Create `/run/vercel/share/w8/q` (with sudo, owned by you) and unpack `.scratch/compare.tar.xz` there.
   Link a server built from the branch as `q/new` (the debug build that the tests share will do) and start it with
   `bash serve.sh new 9200`. Then, in `q`:
   - `BIN=new python3 cmpt.py 9200 di js vp vg vh st tm sq wr fx0 cn0`, then ct0 and ct1 if there is time (several thousand
     queries each). It writes `r-SET-9200.txt`.
   - `python3 regress.py 9100 9200 SETS...` prints how the counts changed from main (9100 are main's saved answers) and every
     query that got WORSE.
   - For Spark's own SQL tests: clone apache/spark at tag v4.1.1 (depth 1, sparse: `sql/core/src/test/resources`) as
     `/run/vercel/share/w8/spark-src`, then `python3 tables.py 9200`, `python3 golden.py 9200 g-new.json` and
     `python3 gregress.py g-base.json g-new.json`.
   Fix what got worse where the cause is one of the topics (both servers failing, or the new one refusing what Spark refuses,
   is right). Then fix the WRONG and LS ERROR answers in di, js, vp, vg, vh, st, tm, sq and wr that are quick to fix.
4. Commit locally as you go. One topic per commit, with the subject `fixup <topic>: what`, also for gold
   data (formatting alone goes into `fixup fmt`). If a fix belongs to none of the topics, use `fixup other: what`. Do not push.

Return a table of test counts per crate, the failures that remain with their messages, the output of regress.py and
gregress.py after your last fix (counts, and all that is still worse), what is still WRONG in the small sets in a line each,
and what you were unsure of. For the commits: `git format-patch --stdout SCRATCH_COMMIT..HEAD | xz -9e | base64 -w 0 > .context/tmp/p.b64`
(SCRATCH_COMMIT is the "scratch" commit), its size and sha256 (also of the uncompressed patch), then print it in pieces of
20000 characters, each with its own command, so that I can copy it from the output.
Time budget: 150 minutes. Do all of step 1 and 2 before step 3.
