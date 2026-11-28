// Copyright 2026 RisingWave Labs
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Filters on group columns below a top-n per group or a deduplication
//! (`batch_push_filters_below_group_topn`, `streaming_push_filters_below_group_topn`).
//!
//! The predicate pushdown of `LogicalTopN` and `LogicalDedup` keeps every conjunct above the
//! operator: a filter on the other columns does change which rows a top-n keeps. A conjunct that
//! reads only columns of the group key does not:
//!
//! ```text
//! Filter(k LIKE 'a%')                    TopN(group k, order ts DESC, limit 1)
//! └─TopN(group k, order ts DESC, limit 1)  =>  └─Filter(k LIKE 'a%')
//!   └─x                                        └─x
//! ```
//!
//! and the filter then goes on down with the predicate pushdown (into the branches of a union,
//! below an aggregation on the same key, into a scan).
//!
//! Why the result is the same. Let the conjunct `p` read only columns of the group key `G`, all of
//! types whose equal values are identical (see `is_simple_type`: the integers, `varchar`, the
//! dates and times, `boolean`; not `numeric`, where `1.0 = 1.00` have two text forms, nor
//! `interval`, `jsonb` or floats), and hold no impure function and no `now()`. All the rows of a
//! group are equal on `G`, hence identical on the columns that `p` reads, and `p` (deterministic)
//! has the same value on all of them: below the operator, it keeps all the rows of a group or none
//! of them. The operator computes each group from the rows of that group only, so it outputs the
//! same rows for each group that `p` keeps, and nothing for the others; above it, `p` keeps the
//! output rows of exactly the same groups. `NULL` keys: a group of `NULL` keys is a group like any
//! other, and `p` is `NULL` (not `TRUE`) on all of its rows alike. The output columns of a top-n
//! and of a deduplication are those of their input, at the same index.
//!
//! In a streaming job the filter becomes stateless and the top-n (or deduplication) keeps the
//! state of the kept groups only: a reduction of the state, data independent.

use risingwave_common::catalog::Schema;

use super::never_true_predicate_rule::is_simple_type;
use crate::expr::ExprImpl;
use crate::utils::Condition;

/// Splits `predicate`, above a top-n per group or a deduplication grouped by the columns `group`
/// (`schema` being the output of the operator, which is also its input), into the conjuncts that
/// stay above it and those that may move below it. See the module documentation.
pub fn split_group_key_conjuncts(
    predicate: Condition,
    group: &[usize],
    schema: &Schema,
) -> (Condition, Condition) {
    let (pushed, kept): (Vec<ExprImpl>, Vec<ExprImpl>) = predicate
        .conjunctions
        .into_iter()
        .partition(|expr| reads_only_group_columns(expr, group, schema));
    (
        Condition { conjunctions: kept },
        Condition {
            conjunctions: pushed,
        },
    )
}

fn reads_only_group_columns(expr: &ExprImpl, group: &[usize], schema: &Schema) -> bool {
    let read = expr.collect_input_refs(schema.len());
    read.count_ones(..) > 0
        && read
            .ones()
            .all(|c| group.contains(&c) && is_simple_type(&schema.fields()[c].data_type))
        && !expr.is_impure()
        && expr.count_nows() == 0
}
