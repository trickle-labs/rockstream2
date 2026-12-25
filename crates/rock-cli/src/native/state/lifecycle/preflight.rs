//! Bounded structural pass before decoding an online WAL head into State.
use super::{ONLINE_HEAD, Outcome, Plan, ROWS, TAIL, bounded_sequence};
use serde::Deserialize;
use serde::de::{IgnoredAny, MapAccess, Visitor};
use std::fmt;

struct Map32;

impl<'de> Deserialize<'de> for Map32 {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Count;
        impl<'de> Visitor<'de> for Count {
            type Value = Map32;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("map with at most 32 entries")
            }
            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                for index in 0..=ROWS {
                    if map.next_key::<IgnoredAny>()?.is_none() {
                        return Ok(Map32);
                    }
                    if index == ROWS {
                        return Err(serde::de::Error::custom("online map capacity"));
                    }
                    map.next_value::<IgnoredAny>()?;
                }
                unreachable!()
            }
        }
        deserializer.deserialize_map(Count)
    }
}

fn bounded_opt_seq<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Vec<IgnoredAny>>, D::Error> {
    bounded_sequence::<_, IgnoredAny, ROWS>(deserializer).map(Some)
}

#[derive(Deserialize)]
struct Head(StateHead, [usize; 3]);

#[derive(Deserialize)]
struct StateHead {
    #[serde(default)]
    ms146: Option<bool>,
    #[serde(default)]
    ms147: Option<bool>,
    #[serde(default)]
    seed: Option<SeedReceipt>,
    #[serde(default)]
    overlap: Option<Overlap>,
    #[serde(default)]
    binding: Option<Binding>,
    #[serde(default)]
    lifecycle: Option<Lifecycle>,
    #[serde(default)]
    delivery: Option<super::super::delivery::Delivery>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SeedReceipt {
    count: usize,
    encoded_bytes: usize,
    digest: [u8; 32],
}

const MAX_DELIVERY_BYTES: usize = super::super::seal::DELIVERY;

#[derive(Deserialize)]
struct Overlap {
    r2: Map32,
    r3: Map32,
    r4: Map32,
    r5: Map32,
}

#[derive(Deserialize)]
struct Binding {
    #[serde(deserialize_with = "bounded_sequence::<_, _, 0>")]
    gaps: Vec<IgnoredAny>,
}

#[derive(Deserialize)]
struct Application {
    #[serde(deserialize_with = "bounded_sequence::<_, _, ROWS>")]
    rows: Vec<IgnoredAny>,
}

#[derive(Deserialize)]
struct Lifecycle {
    rows: Map32,
    app: Option<Application>,
    #[serde(default, deserialize_with = "bounded_opt_seq")]
    coverage: Option<Vec<IgnoredAny>>,
    #[serde(default)]
    coverage_count: Option<usize>,
    #[serde(default)]
    last: Option<Intent>,
}

#[derive(Deserialize)]
struct Intent {
    phase: Phase,
    #[serde(default)]
    profile_plan: Option<Plan>,
}

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum Phase {
    Pending(Build),
    Active(IgnoredAny),
    Cancelled(IgnoredAny),
    Dropped,
}

#[derive(Deserialize)]
struct Build {
    #[serde(default, deserialize_with = "bounded_opt_seq")]
    snapshot: Option<Vec<IgnoredAny>>,
    #[serde(default)]
    snapshot_count: Option<usize>,
    #[serde(deserialize_with = "bounded_sequence::<_, _, TAIL>")]
    tail: Vec<Delta>,
}

#[derive(Deserialize)]
struct Delta {
    #[serde(deserialize_with = "bounded_sequence::<_, _, ROWS>")]
    changes: Vec<IgnoredAny>,
}

pub(in crate::native) fn preflight(
    bytes: &[u8],
    format: crate::native::NativeFormat,
) -> Outcome<()> {
    if bytes.len() > ONLINE_HEAD {
        return Err("oversized online head".into());
    }
    let mut deserializer = serde_json::Deserializer::from_slice(bytes);
    let Head(state, counts) = Head::deserialize(&mut deserializer)?;
    deserializer.end()?;
    let source_rows = format.source_rows();
    if counts[0] > source_rows || counts[1..].iter().any(|&n| n > ROWS) {
        return Err("WAL head state capacity".into());
    }
    if format == crate::native::NativeFormat::Ms147 {
        if state.ms147 != Some(true) || state.ms146.is_some() {
            return Err("ms147 format mismatch".into());
        }
        let seed = state.seed.as_ref();
        if seed.is_some_and(|s| {
            s.count > source_rows || s.encoded_bytes > 64 << 10 || s.digest == [0; 32]
        }) {
            return Err("invalid ms147 seed receipt".into());
        }
    } else if format == crate::native::NativeFormat::Ms146 {
        if state.ms146 != Some(true) || state.ms147.is_some() || state.seed.is_some() {
            return Err("ms146 format mismatch".into());
        }
    } else if state.ms146.is_some() || state.ms147.is_some() || state.seed.is_some() {
        return Err("unexpected keyed state format".into());
    }
    let Some(lifecycle) = state.lifecycle else {
        return Err("head has no online lifecycle".into());
    };
    if state
        .binding
        .is_some_and(|binding| !binding.gaps.is_empty())
    {
        return Err("online binding gaps".into());
    }
    if format.keyed() {
        if lifecycle.coverage.is_some()
            || lifecycle.coverage_count.is_none_or(|count| count > source_rows)
        {
            return Err("invalid keyed coverage".into());
        }
    } else if lifecycle.coverage_count.is_some()
        || lifecycle.coverage.as_ref().is_some_and(|c| c.len() > ROWS)
    {
        return Err("invalid legacy coverage".into());
    }
    let _ = state
        .overlap
        .map(|overlap| (overlap.r2, overlap.r3, overlap.r4, overlap.r5));
    let _ = (lifecycle.rows, lifecycle.app.map(|a| a.rows));
    if let Some(delivery) = state.delivery
        && serde_json::to_vec(&delivery)?.len() > MAX_DELIVERY_BYTES
    {
        return Err("delivery record capacity".into());
    }
    let has_intent = lifecycle.last.is_some();
    let profile_plan = lifecycle.last.as_ref().and_then(|intent| intent.profile_plan);
    if let Some(Intent {
        phase: Phase::Pending(build),
        ..
    }) = lifecycle.last
    {
        let valid_snapshot = if format.keyed() {
            build.snapshot.is_none()
                && build.snapshot_count
                    .is_some_and(|count| count <= source_rows)
        } else {
            build.snapshot_count.is_none()
                && build.snapshot.as_ref().is_some_and(|s| s.len() <= ROWS)
        };
        if !valid_snapshot
            || build
                .tail
                .iter()
                .try_fold(0usize, |sum, delta| sum.checked_add(delta.changes.len()))
                .is_none_or(|sum| sum > ROWS)
        {
            return Err("online build capacity".into());
        }
    }
    if lifecycle.coverage.is_some() && profile_plan.is_some() {
        return Err("invalid legacy lifecycle profile plan".into());
    }
    if has_intent && format == crate::native::NativeFormat::Ms147 {
        if profile_plan != Some(Plan::Indexed) {
            return Err("ms147 lifecycle plan".into());
        }
    } else if profile_plan.is_some() {
        return Err("unexpected lifecycle profile plan".into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::preflight;
    use serde_json::{Value, json};

    fn base() -> Value {
        json!([{
            "overlap": {"r2": {}, "r3": {}, "r4": {}, "r5": {}},
            "binding": {"gaps": []},
            "lifecycle": {"rows": {}, "coverage": [], "last": null}
        }, [0, 0, 0]])
    }

    #[test]
    fn application_rows_are_bounded_before_typed_decode() {
        for size in [32, 33] {
            let mut head = base();
            head[0]["lifecycle"]["app"] = json!({"query":1, "rows":vec![0; size]});
            assert_eq!(
                preflight(&serde_json::to_vec(&head).unwrap(), false).is_ok(),
                size == 32
            );
        }
    }

    fn names(n: usize) -> Value {
        let mut map = serde_json::Map::new();
        for i in 0..n {
            map.insert(format!("r{i}"), json!(1));
        }
        Value::Object(map)
    }

    fn pending(snapshot: usize, tail: &[usize]) -> Value {
        json!({
            "snapshot": (0..snapshot).map(|i| json!(["C", i, "N"])).collect::<Vec<_>>(),
            "tail": tail.iter().map(|n| json!({"changes": (0..*n).map(|_| json!({})).collect::<Vec<_>>()})).collect::<Vec<_>>()
        })
    }

    fn accepted(head: &Value) -> bool {
        preflight(&serde_json::to_vec(head).unwrap(), false).is_ok()
    }

    fn accepted_ms146(head: &Value) -> bool {
        preflight(&serde_json::to_vec(head).unwrap(), true).is_ok()
    }

    #[test]
    fn ms146_and_legacy_preflight_are_strictly_isolated() {
        let legacy = base();
        assert!(accepted(&legacy));
        assert!(!accepted_ms146(&legacy));

        let mut ms146 = json!([{
            "ms146": true,
            "overlap": {"r2": {}, "r3": {}, "r4": {}, "r5": {}},
            "binding": {"gaps": []},
            "lifecycle": {"rows": {}, "coverage_count": 32, "last": {
                "phase": {"pending": {"snapshot_count": 32, "tail": []}}
            }}
        }, [32, 0, 0]]);
        assert!(accepted_ms146(&ms146));
        assert!(!accepted(&ms146));

        // Excess coverage_count / snapshot_count fail closed.
        ms146[0]["lifecycle"]["coverage_count"] = json!(33);
        assert!(!accepted_ms146(&ms146));
        ms146[0]["lifecycle"]["coverage_count"] = json!(32);
        ms146[0]["lifecycle"]["last"]["phase"]["pending"]["snapshot_count"] = json!(33);
        assert!(!accepted_ms146(&ms146));
        ms146[0]["lifecycle"]["last"]["phase"]["pending"]["snapshot_count"] = json!(32);

        // Inline coverage or snapshot inside ms146 head fails closed.
        ms146[0]["lifecycle"]["coverage"] = json!([]);
        assert!(!accepted_ms146(&ms146));
        ms146[0]["lifecycle"]
            .as_object_mut()
            .unwrap()
            .remove("coverage");
        ms146[0]["lifecycle"]["last"]["phase"]["pending"]["snapshot"] = json!([]);
        assert!(!accepted_ms146(&ms146));

        // coverage_count inside legacy head fails closed.
        let mut mixed_legacy = base();
        mixed_legacy[0]["lifecycle"]["coverage_count"] = json!(0);
        assert!(!accepted(&mixed_legacy));
    }

    fn delivery_with_view(rows: usize, totals: usize) -> Value {
        let mut state = super::super::State::new("source".into());
        state.init_application(rock_sql::ApplicationQuery::RegionalSales);
        state.init_delivery("test").unwrap();
        let mut delivery = serde_json::to_value(state.delivery.as_ref().unwrap()).unwrap();
        delivery["target"] = json!("view");
        delivery["history"] = json!(
            (0..4)
                .map(|sequence| {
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
                    json!({
                        "delivery_sequence": sequence,
                        "parent": sequence,
                        "cut": sequence,
                        "xid": 0,
                        "logical": 1,
                        "physical": 1,
                        "mapping": 0,
                        "rows": {"rows": {"view": application}}
                    })
                })
                .collect::<Vec<_>>()
        );
        delivery
    }

    #[test]
    fn cold_preflight_rejects_totals_in_each_view_delivery_position() {
        let mut head = base();
        head[0]["delivery"] = delivery_with_view(32, 0);
        preflight(&serde_json::to_vec(&head).unwrap(), false).unwrap();
        head[0]["delivery"] = delivery_with_view(32, 32);
        assert!(!accepted(&head));
    }

    #[test]
    fn accepts_exact_online_limits() {
        let mut head = base();
        for key in ["r2", "r3", "r4", "r5"] {
            head[0]["overlap"][key] = names(32);
        }
        head[0]["lifecycle"]["rows"] = names(32);
        head[0]["lifecycle"]["coverage"] =
            json!((0..32).map(|i| json!(["C", i, "N"])).collect::<Vec<_>>());
        head[0]["lifecycle"]["last"] = json!({"phase":{"pending":pending(32, &[8, 8, 8, 8])}});
        assert!(accepted(&head));
    }

    #[test]
    fn rejects_individual_and_aggregate_overflow_and_binding_gaps() {
        for key in ["r2", "r3", "r4", "r5"] {
            let mut head = base();
            head[0]["overlap"][key] = names(33);
            assert!(!accepted(&head), "{key}");
        }
        let mut head = base();
        head[0]["lifecycle"]["rows"] = names(33);
        assert!(!accepted(&head));
        head = base();
        head[0]["lifecycle"]["coverage"] =
            json!((0..33).map(|i| json!(["C", i, "N"])).collect::<Vec<_>>());
        assert!(!accepted(&head));
        head = base();
        head[0]["lifecycle"]["last"] = json!({"phase":{"pending":pending(33, &[])}});
        assert!(!accepted(&head));
        head[0]["lifecycle"]["last"] = json!({"phase":{"pending":pending(0, &[0, 0, 0, 0, 0])}});
        assert!(!accepted(&head));
        head[0]["lifecycle"]["last"] = json!({"phase":{"pending":pending(0, &[9, 8, 8, 8])}});
        assert!(!accepted(&head));
        head = base();
        head[0]["binding"]["gaps"] = json!([{}]);
        assert!(!accepted(&head));
    }
}
