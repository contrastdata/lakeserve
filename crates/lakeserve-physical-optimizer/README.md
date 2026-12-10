# lakeserve-physical-optimizer

This crate holds Lakeserve's physical optimizer rules and the order in which a session runs them
among DataFusion's (`get_physical_optimizers` in `src/lib.rs`). The rules include the join reorder,
semi-join pushdown, the partitioning of scans and aggregates, and the propagation of empty inputs.
The estimates they plan with come from the session's statistics registry in `src/statistics/`.

## Layout

- `src/lib.rs`: `get_physical_optimizers`, the rules in order, with a comment on each placement
  that depends on another rule.
- `src/statistics/`: `statistics_registry`, the providers that estimate rows and distinct values:
  joins by the domains of their keys (`join.rs`), filters (`filter.rs` and the files it uses),
  aggregates, groups of columns, and what earlier queries observed (`history.rs`).
  `session_statistics` gives a rule the session's registry.
- `src/join_shape/`: the shape of a hash join, meaning which input builds and whether the build is
  collected or both inputs are partitioned. It holds the thresholds, sizes, shared builds and the
  clustering check that every rule deciding a shape applies, and `disagreements`, which finds the
  joins whose shapes changed between two plans.
- `src/join_reorder/`: the cost-based join reorder. `builder.rs` turns a region of inner joins
  into a query graph, `cardinality_estimator.rs` estimates the joins it considers, `enumerator.rs`
  and `enumerator/` search the orders (dynamic programming, greedy beyond its limit),
  `cost_model.rs` costs them, and `reconstructor.rs` builds the plan. `early_filter/` is
  `EarlySemiJoinReduction`, which runs earlier.
- The other files are a rule each.

## Adding or changing a rule

These keep one decision in one place, so that a rule doesn't quietly undo what another one costed.

- **Join shapes.** Decide a build side or partition mode with `join_shape`, not with
  thresholds of your own. The join reorder decides the shapes of the joins it plans, and the rules
  after it leave them alone. A rule after the reorder that has to reshape a join, for something
  the reorder's model leaves out, is listed in `RESHAPING_RULES` in
  `lakeserve-session/src/tests/server_plans.rs` with the reason.
- **Estimates.** Read rows and distinct values through `session_statistics`, and improve an
  estimate as a provider in `src/statistics/`, where every rule sees it. The join reorder
  estimates every join it considers with `join_statistics` (`statistics/join/estimate.rs`), the
  function that the session's statistics estimate a join of a plan with, from the statistics of
  the plans it joins. A better estimate of joins belongs there, and reaches the reorder and every
  later rule alike. Keep what that function reads of its inputs in their statistics or in a key's
  `KeyLineage`, which the reorder carries for the plans it has not built yet.
- **Placement.** Put a rule in `get_physical_optimizers` next to the rules it depends on, and
  say why in a comment if its place matters.

## Tests

- `join_shape/join_selection_tests.rs` runs DataFusion's `JoinSelection` on joins of known sizes
  and checks that `join_shape` collects the same builds. If a DataFusion upgrade changes join
  selection, this test fails.
- `lakeserve-session/src/tests/server_plans.rs` plans every TPC-DS and TPC-H statement through
  the server's rule stack over tables with the statistics of the benchmarks at scale factor 100
  (`tests/sf100/`), without data or network:
  - `the_benchmark_queries_plan_on_the_server_stack_over_sf100_statistics` compares each final
    plan with its approved plan in `tests/approved_plans/`. After a change that changes plans on
    purpose, approve them and review the diff:

    ```sh
    LAKESERVE_APPROVE_PLANS=1 cargo test -p lakeserve-session --lib \
      tests::server_plans::the_benchmark_queries_plan_on_the_server_stack_over_sf100_statistics
    ```

  - `the_rules_after_the_join_reorder_keep_its_shapes_and_estimates` fails if a rule after the
    reorder changes the shape of a join it decided, or if the reorder's estimate of a join it
    planned differs from the session's estimate of the join as planned.
  - `print_plan` (ignored) prints one statement's plan, after each rule with `PLAN_RULES` set:
    `PLAN_QUERY=72 PLAN_RULES=1 cargo test -p lakeserve-session --lib print_plan -- --ignored
    --nocapture`.
