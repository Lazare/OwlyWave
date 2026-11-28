# A column determined by the group key kept a stale value (changes reordered across actors)

- **Kind**: upstream bug (stream aggregation, `internal_last_seen_value`). Found as a rare failure
  of the differential test `e2e_test/streaming/merge_set_operation_filters.slt` (the plan without
  the fork rule was the wrong one), then reproduced deterministically enough on CI.
- **Affected versions**: upstream `v3.1.2` and every fork build up to the fix. Nondeterministic:
  it depends on the order in which parallel actors deliver changes.

## Symptom

`AggGroupBySimplifyRule` (upstream) replaces a group key column that the other group key columns
determine with `internal_last_seen_value` (`GROUP BY pk, col` becomes `GROUP BY pk`); several fork
rules do the same. An `EXCEPT` with the key of the table in its output is planned as an anti join
shuffled by all the output columns, then a `DISTINCT` grouped by the key alone:

```sql
create table t (k int primary key, a int, b int);
insert into t values (1, 2, 1);           -- in both branches: not in the view
create materialized view m as
  select k, a from t where a > 1 except select k, a from t where b < 5;
insert into t values (1, 5, 6);           -- overwrites the row: now only in the first branch
select * from m;
-- wrong (sometimes): 1 2     correct: 1 5
```

```text
StreamHashAgg { group_key: [t.k], aggs: [internal_last_seen_value(t.a), count] }
└─StreamExchange { dist: HashShard(t.k) }
  └─StreamHashJoin { type: LeftAnti, predicate: t.k IS NOT DISTINCT FROM t.k AND t.a IS NOT DISTINCT FROM t.a }
    ├─StreamExchange { dist: HashShard(t.k, t.a) } ...
    └─StreamExchange { dist: HashShard(t.k, t.a) } ...
```

## Cause

The update of `(1, 2, 1)` to `(1, 5, 6)` is split by the shuffle on `(k, a)`: the delete of
`(1, 2)` goes to the join actor of `(1, 2)`, the insert of `(1, 5)` to another one. The actor of
`(1, 2)` also receives the delete of the right row `(1, 2)`; when it processes it first, the left
row loses its match and the actor emits `+(1, 2)`, then `-(1, 2)` when the left row goes. The
other actor emits `+(1, 5)`, which may reach the aggregation first: `+(1, 5)`, `+(1, 2)`,
`-(1, 2)`. `internal_last_seen_value` kept the last inserted value and ignored retractions, so the
group kept `2`, with a correct row count, until the next change of the group.

Every row of a group holds the same value of the determined column only at barriers (the
dependency comes from a key, which holds on consistent states). Between two barriers, rows of one
group with different values may coexist when they reach the aggregation through different
actors; nothing orders changes across stream keys (`(k, a)` is the stream key of the join
output). The result of the aggregate depended on that order.

## Fix

`internal_last_seen_value` keeps the value of the last barrier (`base`) and, for each value
(identical values only, see `row::datum_identical`), the net number of rows inserted since. At a
barrier every row of the group holds the current value `v`: the net count of `v` is positive when
the value changed or rows were added, and zero or negative for any other value. The result is the
value with a positive net count (the last inserted one if several, which only happens on an input
that is not consistent), and `base` otherwise. The state is still encoded as the value itself, so
the intermediate state tables of existing streaming jobs are read the same and their aggregations
are corrected on upgrade, without a new plan (a group that already holds a stale value is
corrected on its next insertion). Commit "fix(expr): make internal_last_seen_value independent of
the order of changes" on branch `proto/plan-reduction-setopfilters-flake`.

## Tests

- `e2e_test/streaming/last_seen_value_reordering.slt` (generator `.gen.py`): 2000 rows updated
  back and forth 25 times between `(2, 1)` and `(5, 6)`, the view compared with the batch query
  after each step; a control view of the same query without the shuffle (the plan of
  `streaming_merge_set_operation_filters`). Before the fix (GitHub run 46194678785, commit
  `f53f95e0df`), the view planned with the shuffle differed from the batch query after 24 of the
  50 steps (15958 differing rows in all, about 16% of the groups after each update to `(5, 6)`);
  the control view never did.
- Unit test `test_last_seen_value_out_of_order` in `src/expr/impl/src/aggregate/first_last_value.rs`.

## Upstream status

Not checked against upstream `main` (the fork's copy of upstream, 2026-11-19, has the same
`if retract { state } else { input }`). No issue known.
