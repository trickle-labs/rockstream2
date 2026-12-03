//! Per-node changed-row stages for a projected join feeding COUNT.
use crate::{
    Budget, Change, Error, MAX_DEPTH, expression, join::charge_result_probe, sort_changes,
};
use arrow_buffer::i256;
use rock_algebra::{Node, Plan};
use rock_core::{Row, Value};

// The join producer has already validated all physical batches. Every pair
// term is at most M² and a Vec has at most usize::MAX terms; i256 therefore
// contains each signed prefix (<2^190). Retain the original i128 terms.
// One filter emits at most one copy per incoming term; multiplied by a
// DECIMAL coefficient below 2^127, each signed coefficient prefix is <2^317.
// The input and output Vec capacities and each copied row are charged to the
// same epoch budget, including their overlap; this is logical, not physical peak.
pub(super) fn apply(
    plan: &Plan,
    changes: Vec<Change>,
    budget: &mut Budget,
) -> Result<Vec<Change>, Error> {
    let changes = apply_inner(plan, changes, budget, 0, false)?;
    group(changes, None, budget)
}
pub(super) fn apply_union(
    plan: &Plan,
    changes: Vec<Change>,
    budget: &mut Budget,
) -> Result<Vec<Change>, Error> {
    let changes = apply_inner(plan, changes, budget, 0, true)?;
    group(changes, None, budget)
}
fn apply_inner(
    plan: &Plan,
    changes: Vec<Change>,
    budget: &mut Budget,
    depth: usize,
    union_anchor: bool,
) -> Result<Vec<Change>, Error> {
    if depth >= MAX_DEPTH {
        return Err(Error::WorkLimit);
    }
    budget.work(1)?;
    let input = match plan.node() {
        Node::InnerJoin { .. } if !union_anchor => return Ok(changes),
        Node::UnionAll { .. } if union_anchor => return Ok(changes),
        Node::Project { input, .. } | Node::Filter { input, .. } => input,
        _ => unreachable!("admitted ordered stages"),
    };
    let changes = apply_inner(input, changes, budget, depth + 1, union_anchor)?;
    group(changes, Some(plan), budget)
}
fn group(
    mut changes: Vec<Change>,
    stage: Option<&Plan>,
    budget: &mut Budget,
) -> Result<Vec<Change>, Error> {
    sort_changes(&mut changes, budget, false)?;
    let mut out = Vec::new();
    budget.reserve(&mut out, changes.len())?;
    let mut start = 0;
    while start < changes.len() {
        let mut end = start + 1;
        let mut weight = i256::from(changes[start].weight);
        while end < changes.len() {
            charge_result_probe(budget, &changes[start].row)?;
            if changes[start].row != changes[end].row {
                break;
            }
            budget.work(32)?;
            weight = weight
                .checked_add(i256::from(changes[end].weight))
                .ok_or(Error::Overflow)?;
            end += 1;
        }
        if weight != i256::ZERO {
            if let Some(stage) = stage {
                if let Some(row) = single_stage(stage, &changes[start].row, budget)? {
                    for change in &changes[start..end] {
                        out.push(Change {
                            row: budget.copy_row(&row)?,
                            weight: change.weight,
                        });
                    }
                }
            } else {
                for change in &changes[start..end] {
                    out.push(Change {
                        row: budget.copy_row(&change.row)?,
                        weight: change.weight,
                    });
                }
            }
        }
        start = end;
    }
    Ok(out)
}
fn single_stage(plan: &Plan, row: &Row, budget: &mut Budget) -> Result<Option<Row>, Error> {
    budget.work(1)?;
    match plan.node() {
        Node::Filter { input, predicate } => {
            if expression(predicate, input.schema(), row, budget, 0)? == Value::Boolean(true) {
                Ok(Some(budget.copy_row(row)?))
            } else {
                Ok(None)
            }
        }
        Node::Project { input, expressions } => {
            let mut values = Vec::new();
            budget.reserve(&mut values, expressions.len())?;
            for projection in expressions {
                values.push(expression(
                    &projection.expr,
                    input.schema(),
                    row,
                    budget,
                    0,
                )?);
            }
            budget.work(values.len())?;
            Ok(Some(
                Row::new(plan.schema(), values).expect("validated ordered projection"),
            ))
        }
        _ => unreachable!("admitted stage"),
    }
}
