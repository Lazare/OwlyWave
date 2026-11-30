// Copyright 2024 RisingWave Labs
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

use risingwave_common::types::{Datum, ScalarRefImpl};
use risingwave_common_estimate_size::EstimateSize;
use risingwave_expr::aggregate::AggStateDyn;
use risingwave_expr::{ExprError, aggregate};

/// Note that different from `min` and `max`, `first_value` doesn't ignore `NULL` values.
///
/// ```slt
/// statement ok
/// create table t(v1 int, ts int);
///
/// statement ok
/// insert into t values (null, 1), (2, 2), (null, 3);
///
/// query I
/// select first_value(v1 order by ts) from t;
/// ----
/// NULL
///
/// statement ok
/// drop table t;
/// ```
#[aggregate("first_value(any) -> any")]
fn first_value(state: &mut FirstValueState, input: Option<ScalarRefImpl<'_>>) {
    if state.0.is_none() {
        state.0 = Some(input.map(|x| x.into_scalar_impl()));
    }
}

#[derive(Debug, Clone, Default, EstimateSize)]
struct FirstValueState(Option<Datum>);

impl AggStateDyn for FirstValueState {}

impl From<&FirstValueState> for Datum {
    fn from(state: &FirstValueState) -> Self {
        if let Some(state) = &state.0 {
            state.clone()
        } else {
            None
        }
    }
}

/// The state is encoded as a list of the first value, empty when there is no value yet, so that a
/// first value `NULL` is kept.
impl risingwave_expr::aggregate::AggStateEncoding for FirstValueState {
    fn encoded_type(ctx: &risingwave_expr::expr::Context) -> risingwave_common::types::DataType {
        risingwave_common::types::DataType::list(ctx.return_type.clone())
    }

    fn encode(&self, ctx: &risingwave_expr::expr::Context) -> risingwave_expr::Result<Datum> {
        let list = risingwave_common::types::ListValue::from_datum_iter(
            &ctx.return_type,
            self.0.iter().cloned(),
        );
        Ok(Some(list.into()))
    }

    fn decode(datum: Datum, _: &risingwave_expr::expr::Context) -> risingwave_expr::Result<Self> {
        let first = match datum {
            Some(risingwave_common::types::ScalarImpl::List(list)) => list
                .iter()
                .next()
                .map(risingwave_common::types::ToOwnedDatum::to_owned_datum),
            _ => return Err(ExprError::InvalidState("expect a list".into())),
        };
        Ok(Self(first))
    }
}

/// Note that different from `min` and `max`, `last_value` doesn't ignore `NULL` values.
///
/// ```slt
/// statement ok
/// create table t(v1 int, ts int);
///
/// statement ok
/// insert into t values (null, 1), (2, 2), (null, 3);
///
/// query I
/// select last_value(v1 order by ts) from t;
/// ----
/// NULL
///
/// statement ok
/// drop table t;
/// ```
#[aggregate(
    "last_value(*) -> auto",
    state = "ref",
    type_infer = "|args| Ok(args[0].clone())"
)] // TODO(rc): `last_value(any) -> any`
fn last_value<T>(_: Option<T>, input: Option<T>) -> Option<T> {
    input
}

#[aggregate(
    "internal_last_seen_value(*) -> auto",
    state = "ref",
    internal,
    type_infer = "|args| Ok(args[0].clone())"
)]
fn internal_last_seen_value<T>(state: Option<T>, input: Option<T>, retract: bool) -> Option<T> {
    // A NULL input is a value like any other: the planner uses this aggregate for a column that
    // a group key determines (`GROUP BY pk, col` becomes `GROUP BY pk`), and the column may be
    // updated to NULL. Skipping NULL inputs kept the previous value.
    if retract { state } else { input }
}

#[aggregate("arg_min(any, any) -> any", rewritten)]
fn _arg_min() {}

#[aggregate("arg_max(any, any) -> any", rewritten)]
fn _arg_max() {}
