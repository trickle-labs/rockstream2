#![cfg(rockstream_w1_ladder)]
//! Instrumented verification build only; normal engine builds expose no hooks.
use rock_core::RelationId;
pub use rock_engine::{Error, JoinCountEngine, Limits, w1_observe};
use rock_sql::{Relation, bind_join};

#[path = "../../rock-engine/src/w1_work.rs"]
mod w1_work;

#[test]
fn original_sql_w1_fixed_delta_ladder() {
    let (customers, orders) = w1_work::schemas();
    let plan = bind_join(
        include_str!("../../../fixtures/w1g/query.sql"),
        &[
            Relation {
                name: "customers",
                id: RelationId(1),
                schema: &customers,
            },
            Relation {
                name: "orders",
                id: RelationId(2),
                schema: &orders,
            },
        ],
    )
    .unwrap();
    w1_work::check_ladder(&plan, &customers, &orders);
}
