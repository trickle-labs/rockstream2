use super::super::{Outcome, Row, State};
use crate::native::view::Application;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

const MAX_POSITION_ROWS: usize = 32;
const MAX_DELTA_ROWS: usize = 64;
const PAGE_ROWS: usize = 8;
const MAX_OUTPUT_BYTES: usize = 8 * 1024;

type SaleRow = (String, i64, String);
type OrderRow = (i64, i64, i64);
type BalanceRow = (i64, String);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(in crate::native) enum Target {
    Sales,
    Group,
    View,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Output {
    rows: Rows,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Rows {
    Sales(#[serde(deserialize_with = "bounded_sales")] Vec<SaleRow>),
    #[serde(deserialize_with = "decode_group")]
    Group {
        orders: Vec<OrderRow>,
        #[serde(skip_serializing)]
        balances: Vec<BalanceRow>,
    },
    View(#[serde(deserialize_with = "Application::deserialize_output")] Application),
}

fn bounded_sales<'de, D>(deserializer: D) -> Result<Vec<SaleRow>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    super::super::bounded_sequence::<_, SaleRow, MAX_POSITION_ROWS>(deserializer)
}

fn bounded_orders<'de, D>(deserializer: D) -> Result<Vec<OrderRow>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    super::super::bounded_sequence::<_, OrderRow, MAX_POSITION_ROWS>(deserializer)
}

// Persist each order once. Hydrate its deterministic aggregate once per
// position under the same combined row reservation used at publication.
fn decode_group<'de, D>(deserializer: D) -> Result<(Vec<OrderRow>, Vec<BalanceRow>), D::Error>
where
    D: serde::Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Group {
        #[serde(deserialize_with = "bounded_orders")]
        orders: Vec<OrderRow>,
    }
    let Group { orders } = Group::deserialize(deserializer)?;
    let totals = balances(&orders).map_err(serde::de::Error::custom)?;
    Ok((orders, totals))
}

impl Output {
    pub(super) fn select(state: &State, target: Target) -> Outcome<Self> {
        if state.images.len() > MAX_POSITION_ROWS {
            return Err("delivery image capacity".into());
        }
        let rows = match target {
            Target::Sales => {
                if state.sales.len() > 16 {
                    return Err("sales output capacity".into());
                }
                Rows::Sales(
                    state
                        .sales
                        .iter()
                        .map(|(region, (count, cents))| (region.clone(), *count, cents.clone()))
                        .collect(),
                )
            }
            Target::Group => {
                let mut orders: Vec<_> = state
                    .images
                    .values()
                    .filter_map(|row| match row {
                        Row::O(id, customer, cents) => Some((*id, *customer, *cents)),
                        Row::C(..) => None,
                    })
                    .collect();
                if orders.len() > MAX_POSITION_ROWS {
                    return Err("orders group row capacity".into());
                }
                orders.sort_unstable_by_key(|(id, _, _)| *id);
                let balances = balances(&orders)?;
                Rows::Group { orders, balances }
            }
            Target::View => {
                let app = state
                    .active_application()
                    .ok_or("missing active view")?
                    .output_copy();
                if !app.output_only() {
                    return Err("view output contains non-output state".into());
                }
                Rows::View(app)
            }
        };
        let output = Self { rows };
        output.validate(target)?;
        Ok(output)
    }

    pub(super) fn validate(&self, target: Target) -> Outcome<()> {
        let valid = match (&self.rows, target) {
            (Rows::Sales(rows), Target::Sales) => {
                rows.len() <= 16
                    && rows.windows(2).all(|pair| pair[0].0 < pair[1].0)
                    && rows.iter().all(|(region, count, cents)| {
                        region.len() <= 32
                            && !region.contains('\0')
                            && (1..=31).contains(count)
                            && canonical_i128(cents)
                    })
            }
            (
                Rows::Group {
                    orders,
                    balances: stored,
                },
                Target::Group,
            ) => {
                let total = orders
                    .len()
                    .checked_add(stored.len())
                    .ok_or("group row count overflow")?;
                orders.len() <= MAX_POSITION_ROWS
                    && stored.len() <= MAX_POSITION_ROWS
                    && total <= MAX_POSITION_ROWS
                    && orders.windows(2).all(|pair| pair[0].0 < pair[1].0)
                    && stored.windows(2).all(|pair| pair[0].0 < pair[1].0)
                    && balances(orders)? == *stored
            }
            (Rows::View(app), Target::View) => {
                let query_id = app.query.id();
                let rows = app_rows(app)?;
                let total =
                    rows.iter()
                        .try_fold(0usize, |total, (_, weight)| -> Outcome<usize> {
                            if !(1..=32).contains(weight) {
                                return Err("invalid application weight".into());
                            }
                            total
                                .checked_add(usize::try_from(*weight)?)
                                .ok_or_else(|| "application row count overflow".into())
                        })?;
                app.output_only()
                    && (1..=10).contains(&query_id)
                    && total <= MAX_POSITION_ROWS
                    && rows.windows(2).all(|pair| pair[0].0 < pair[1].0)
            }
            _ => return Err("delivery target mismatch".into()),
        };
        if !valid {
            return Err("invalid delivery output".into());
        }
        if serde_json::to_vec(self)?.len() > MAX_OUTPUT_BYTES {
            return Err("delivery output byte capacity".into());
        }
        Ok(())
    }

    pub(super) fn page(
        &self,
        previous: Option<&Self>,
        ordinal: usize,
    ) -> Outcome<Option<(&'static str, Value, bool)>> {
        let target = self.target();
        self.validate(target)?;
        if let Some(previous) = previous {
            previous.validate(target)?;
        }
        let ordinal = ordinal.checked_sub(1).ok_or("page ordinal is one-based")?;
        let pages = match (&self.rows, previous.map(|p| &p.rows)) {
            (Rows::Sales(current), None) => vec![("sales", diff_singles(None, current)?)],
            (Rows::Sales(current), Some(Rows::Sales(old))) => {
                vec![("sales", diff_singles(Some(old), current)?)]
            }
            (Rows::Group { orders, balances }, None) => vec![
                ("orders", diff_singles(None, orders)?),
                ("balances", diff_singles(None, balances)?),
            ],
            (
                Rows::Group { orders, balances },
                Some(Rows::Group {
                    orders: old_orders,
                    balances: old_balances,
                }),
            ) => vec![
                ("orders", diff_singles(Some(old_orders), orders)?),
                ("balances", diff_singles(Some(old_balances), balances)?),
            ],
            (Rows::View(current), None) => {
                vec![("view", diff_weighted(&[], &app_rows(current)?)?)]
            }
            (Rows::View(current), Some(Rows::View(old))) => {
                if old.query != current.query {
                    return Err("view definition changed".into());
                }
                vec![("view", diff_weighted(&app_rows(old)?, &app_rows(current)?)?)]
            }
            _ => return Err("delivery target mismatch".into()),
        };

        let mut offset = ordinal;
        for (member, rows) in pages {
            if rows.len() > MAX_DELTA_ROWS {
                return Err("delivery delta row capacity".into());
            }
            let count = rows.len().div_ceil(PAGE_ROWS).max(1);
            if offset < count {
                let start = offset * PAGE_ROWS;
                let end = (start + PAGE_ROWS).min(rows.len());
                let values = rows[start..end].to_vec();
                return Ok(Some((member, Value::Array(values), offset + 1 == count)));
            }
            offset -= count;
        }
        Ok(None)
    }

    pub(super) fn read(&self) -> Outcome<Value> {
        self.validate(self.target())?;
        Ok(match &self.rows {
            Rows::Sales(rows) => json!(rows),
            Rows::Group { orders, balances } => json!({"orders":orders,"balances":balances}),
            Rows::View(app) => Value::Array(
                app_rows(app)?
                    .into_iter()
                    .map(|(row, weight)| {
                        let mut cells = row.cells;
                        cells.push(json!(weight));
                        Value::Array(cells)
                    })
                    .collect(),
            ),
        })
    }

    fn target(&self) -> Target {
        match &self.rows {
            Rows::Sales(_) => Target::Sales,
            Rows::Group { .. } => Target::Group,
            Rows::View(_) => Target::View,
        }
    }
}

fn canonical_i128(value: &str) -> bool {
    value
        .parse::<i128>()
        .is_ok_and(|parsed| parsed.to_string() == value)
}

fn balances(orders: &[OrderRow]) -> Outcome<Vec<BalanceRow>> {
    let remaining = MAX_POSITION_ROWS
        .checked_sub(orders.len())
        .ok_or("group row capacity")?;
    // At most 16 distinct balances can fit alongside their orders.
    let mut totals = Vec::<(i64, i128)>::new();
    totals
        .try_reserve_exact(remaining.min(orders.len()))
        .map_err(|_| "group allocation")?;
    for (_, customer, cents) in orders {
        match totals.binary_search_by_key(customer, |entry| entry.0) {
            Ok(i) => {
                totals[i].1 = totals[i]
                    .1
                    .checked_add(i128::from(*cents))
                    .ok_or("balance sum overflow")?
            }
            Err(i) if totals.len() < remaining => totals.insert(i, (*customer, i128::from(*cents))),
            Err(_) => return Err("group row capacity".into()),
        }
    }
    Ok(totals
        .into_iter()
        .map(|(customer, cents)| (customer, cents.to_string()))
        .collect())
}

#[derive(Clone, Debug)]
struct AppRow {
    key: Vec<u8>,
    cells: Vec<Value>,
}

impl PartialEq for AppRow {
    fn eq(&self, other: &Self) -> bool {
        self.key == other.key
    }
}
impl Eq for AppRow {}
impl PartialOrd for AppRow {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for AppRow {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.key.cmp(&other.key)
    }
}
impl serde::Serialize for AppRow {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        self.cells.serialize(serializer)
    }
}

fn app_rows(app: &Application) -> Outcome<Vec<(AppRow, i64)>> {
    let cells = app.cells();
    let mut rows = Vec::new();
    rows.try_reserve_exact(cells.len())
        .map_err(|_| "delivery view allocation")?;
    for (cells, weight) in cells {
        let key = serde_json::to_vec(&cells)?;
        rows.push((AppRow { key, cells }, weight));
    }
    rows.sort_unstable_by(|left, right| left.0.cmp(&right.0));
    Ok(rows)
}

fn diff_singles<T>(previous: Option<&[T]>, current: &[T]) -> Outcome<Vec<Value>>
where
    T: Clone + Ord + serde::Serialize,
{
    let before: Vec<_> = previous
        .unwrap_or_default()
        .iter()
        .cloned()
        .map(|row| (row, 1))
        .collect();
    let after: Vec<_> = current.iter().cloned().map(|row| (row, 1)).collect();
    diff_weighted(&before, &after)
}

fn diff_weighted<T>(previous: &[(T, i64)], current: &[(T, i64)]) -> Outcome<Vec<Value>>
where
    T: Clone + Ord + serde::Serialize,
{
    let capacity = previous
        .len()
        .checked_add(current.len())
        .ok_or("delivery delta capacity overflow")?;
    if capacity > MAX_DELTA_ROWS {
        return Err("delivery delta row capacity".into());
    }
    let mut result = Vec::new();
    result
        .try_reserve_exact(capacity)
        .map_err(|_| "delivery delta allocation")?;
    let (mut old, mut new) = (0, 0);
    while old < previous.len() || new < current.len() {
        let next = match (previous.get(old), current.get(new)) {
            (Some((left, left_weight)), Some((right, right_weight))) => match left.cmp(right) {
                std::cmp::Ordering::Less => {
                    let weight = left_weight.checked_neg().ok_or("negative output weight")?;
                    result.push(weighted_row(left, weight)?);
                    old += 1;
                    continue;
                }
                std::cmp::Ordering::Greater => {
                    result.push(weighted_row(right, *right_weight)?);
                    new += 1;
                    continue;
                }
                std::cmp::Ordering::Equal => {
                    let weight = right_weight
                        .checked_sub(*left_weight)
                        .ok_or("output weight difference overflow")?;
                    old += 1;
                    new += 1;
                    (left, weight)
                }
            },
            (Some((row, weight)), None) => {
                let weight = weight.checked_neg().ok_or("negative output weight")?;
                result.push(weighted_row(row, weight)?);
                old += 1;
                continue;
            }
            (None, Some((row, weight))) => {
                result.push(weighted_row(row, *weight)?);
                new += 1;
                continue;
            }
            (None, None) => break,
        };
        if next.1 != 0 {
            result.push(weighted_row(next.0, next.1)?);
        }
    }
    if result.len() > MAX_DELTA_ROWS {
        return Err("delivery delta row capacity".into());
    }
    Ok(result)
}

fn weighted_row<T>(row: &T, weight: i64) -> Outcome<Value>
where
    T: serde::Serialize,
{
    let mut value = serde_json::to_value(row)?;
    match &mut value {
        Value::Array(cells) => cells.push(json!(weight)),
        _ => return Err("delivery row is not a tuple".into()),
    }
    Ok(value)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn output(rows: Rows) -> Output {
        Output { rows }
    }

    #[test]
    fn sales_pages_are_bounded_and_weighted() -> Outcome<()> {
        let current = output(Rows::Sales(
            (0..9)
                .map(|i| (format!("r{i}"), 1, i.to_string()))
                .collect(),
        ));
        assert_eq!(
            current.read()?,
            json!([
                ["r0", 1, "0"],
                ["r1", 1, "1"],
                ["r2", 1, "2"],
                ["r3", 1, "3"],
                ["r4", 1, "4"],
                ["r5", 1, "5"],
                ["r6", 1, "6"],
                ["r7", 1, "7"],
                ["r8", 1, "8"]
            ])
        );
        let first = current.page(None, 1)?.expect("first page");
        assert_eq!(first.0, "sales");
        assert!(!first.2);
        assert_eq!(first.1.as_array().map(Vec::len), Some(8));
        assert_eq!(first.1[0], json!(["r0", 1, "0", 1]));
        let second = current.page(None, 2)?.expect("second page");
        assert_eq!(second.1, json!([["r8", 1, "8", 1]]));
        assert!(second.2);
        assert!(current.page(None, 3)?.is_none());
        assert!(current.page(None, 0).is_err());
        Ok(())
    }

    #[test]
    fn group_orders_then_balances_keeps_empty_member_frame() -> Outcome<()> {
        let before = output(Rows::Group {
            orders: vec![(1, 7, 100)],
            balances: vec![(7, "100".into())],
        });
        let after = output(Rows::Group {
            orders: vec![(2, 7, 100)],
            balances: vec![(7, "100".into())],
        });
        assert_eq!(
            after.read()?,
            json!({"orders":[[2,7,100]],"balances":[[7,"100"]]})
        );
        let orders = after.page(Some(&before), 1)?.expect("orders frame");
        assert_eq!(orders.0, "orders");
        assert_eq!(orders.1, json!([[1, 7, 100, -1], [2, 7, 100, 1]]));
        assert!(orders.2);
        let balances = after.page(Some(&before), 2)?.expect("balances frame");
        assert_eq!(balances.0, "balances");
        assert_eq!(balances.1, json!([]));
        assert!(balances.2);
        assert!(after.page(Some(&before), 3)?.is_none());
        Ok(())
    }

    #[test]
    fn aggregate_rows_are_bounded_during_cold_decode() -> Outcome<()> {
        let orders: Vec<_> = (0..16).map(|id| (id, id, 1)).collect();
        let output = output(Rows::Group {
            balances: balances(&orders)?,
            orders,
        });
        let encoded = serde_json::to_vec(&output)?;
        assert_eq!(serde_json::from_slice::<Output>(&encoded)?, output);
        let excess: Vec<_> = (0..17).map(|id| (id, id.min(15), 1)).collect();
        assert!(balances(&excess).is_err());
        let bad = json!({"rows":{"group":{"orders":excess}}});
        assert!(serde_json::from_value::<Output>(bad).is_err());
        let mut forged = serde_json::to_value(&output)?;
        forged["rows"]["group"]["balances"] = json!([[1, "2"]]);
        assert!(serde_json::from_value::<Output>(forged).is_err());
        Ok(())
    }

    #[test]
    fn group_rejects_positions_over_the_combined_row_limit() {
        let mut state = State::new("source".into());
        for id in 0..17 {
            let row = Row::O(id, id, 1);
            state.images.insert(row.key(), row);
        }
        assert!(Output::select(&state, Target::Group).is_err());
    }

    #[test]
    fn group_selection_uses_order_images_for_customer_and_exact_amount() -> Outcome<()> {
        let mut state = State::new("source".into());
        let order = Row::O(7, 19, 12_345);
        state.images.insert(order.key(), order);
        // The legacy projection stores amount and its checked cast, not customer ID.
        state.paired.insert(7, (12_345, 123));
        let selected = Output::select(&state, Target::Group)?;
        assert_eq!(
            selected.read()?,
            json!({"orders":[[7,19,12345]],"balances":[[19,"12345"]]})
        );

        for id in [8, 9] {
            let order = Row::O(id, 20, i64::MAX);
            state.images.insert(order.key(), order);
        }
        let selected = Output::select(&state, Target::Group)?;
        assert_eq!(
            selected.read()?["balances"],
            json!([[19, "12345"], [20, "18446744073709551614"]])
        );
        Ok(())
    }

    #[test]
    fn regional_sales_uses_the_fixed_ms140_application_shape() -> Outcome<()> {
        let app: Application = serde_json::from_str(
            r#"{"query":136,"rows":[[{"RegionalSales":["North",2,3000,0]},1]]}"#,
        )?;
        let current = output(Rows::View(app));
        current.validate(Target::View)?;
        assert_eq!(current.read()?, json!([["North", 2, "3000", 1]]));
        assert_eq!(
            current.page(None, 1)?.expect("regional sales frame"),
            ("view", json!([["North", 2, "3000", 1]]), true)
        );
        Ok(())
    }

    #[test]
    fn view_delivery_rejects_aggregate_totals_before_constructing_them() -> Outcome<()> {
        fn application(rows: usize, totals: usize) -> serde_json::Value {
            let rows = (0..rows)
                .map(|i| json!([{"RegionalSales": [format!("r{i:02}"), 1, 1, 0]}, 1]))
                .collect::<Vec<_>>();
            let mut application = json!({"query": 136, "rows": rows});
            if totals != 0 {
                application["totals"] = (0..totals)
                    .map(|i| (format!("t{i:02}"), json!([1, 1])))
                    .collect::<serde_json::Map<_, _>>()
                    .into();
            }
            application
        }

        let valid = serde_json::from_value::<Output>(json!({
            "rows": {"view": application(32, 0)}
        }))?;
        assert_eq!(valid.read()?.as_array().map(Vec::len), Some(32));

        let oversized = json!({"rows": {"view": application(32, 32)}});
        assert!(serde_json::from_value::<Output>(oversized).is_err());
        Ok(())
    }

    #[test]
    fn application_rows_keep_bag_weight_in_the_view_member() -> Outcome<()> {
        let app: Application =
            serde_json::from_str(r#"{"query":1,"rows":[[{"Customer":[1,"North",10]},2]]}"#)?;
        let current = output(Rows::View(app));
        assert_eq!(current.read()?, json!([[1, "North", 10, 2]]));
        assert_eq!(
            current.page(None, 1)?.expect("view frame"),
            ("view", json!([[1, "North", 10, 2]]), true)
        );
        Ok(())
    }
}
