# Filter that may fail pushed below a top-n per group with an offset

- **Kind**: fork bug (optimizer, error on a valid query), in the predicate pushdown of
  `LogicalTopN` with `batch_push_filters_below_group_topn` / `streaming_push_filters_below_group_topn`
  (TF2 of the streaming plan reduction note). Found by a review of the rule.
- **Affected versions**: prototype branches `proto/plan-reduction-topn-followups` and
  `proto/plan-reduction-int10` only, with the variables on (default off); not in a fork release
  candidate.

## Symptom

```sql
create table ev (id int primary key, k varchar, ts bigint);
insert into ev values (1, 'x', 1), (2, '7', 1), (3, '7', 2);
set batch_push_filters_below_group_topn = true;
select k, ts from (
  select k, ts from (select k, ts, row_number() over (partition by k order by ts desc) as rn
    from ev) s where rn between 2 and 3) s2
where k::int > 5;
```

Correct: one row `7 1` (the outer filter reads the rows of `s2` only; the group `x` has a single
row, which the offset of the top-n skips, so `k::int` is never evaluated on `'x'`). Wrong: the conjunct `k::int > 5` went below the top-n and
raised a cast error on `'x'`.

## Cause

A conjunct on the group columns has the same value on all the rows of a group, so it keeps or
removes whole groups. Without offset (and with a positive limit), a top-n outputs at least one row
of every group, and the conjunct evaluated above raises the same errors. With an offset, a group
of at most `offset` rows outputs nothing, and a conjunct that may fail is evaluated below on rows
that the original query never evaluates it on.

## Fix

With an offset (or a limit of 0), only the conjuncts that cannot fail (`is_infallible`: columns,
literals, comparisons, `IN`, null and boolean tests, `AND`, `OR`, `NOT`, `CASE`, `COALESCE`, casts
that cannot fail) go below the top-n. A deduplication always outputs one row per group: unchanged.
Branch `proto/plan-reduction-tf-guards`.

## Tests

Planner cases in `push_filters_below_group_topn.yaml` (a cast of the key below a top-n without
offset; kept with an offset, the comparison of the key going below).

## Upstream status

Not applicable (fork code).
