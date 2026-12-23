//! A selected result plus the fixed definition used to reconstruct it.
//! All support lives in the view's complete keyed images, including unmatched orders.
use super::*;
use rock_sql::ApplicationQuery::{self, *};
use serde_json::{Value, json};

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
enum Output {
    Customer(i64, String, Option<i64>),
    Region(String),
    Key(Option<i64>),
    Group(Option<i64>, Option<i64>, Option<i64>),
    Pair(Option<i64>, Option<i64>),
}

const _: () = assert!(size_of::<(Output, i64)>() <= 64);

impl Output {
    fn cells(&self) -> Vec<Value> {
        match self {
            Self::Customer(id, region, amount) => vec![json!(id), json!(region), json!(amount)],
            Self::Region(region) => vec![json!(region)],
            Self::Key(key) => vec![json!(key)],
            Self::Group(key, min, max) => vec![json!(key), json!(min), json!(max)],
            Self::Pair(min, max) => vec![json!(min), json!(max)],
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::native) struct Application {
    #[serde(with = "identity")]
    pub(in crate::native) query: ApplicationQuery,
    #[serde(deserialize_with = "crate::native::state::bounded_sequence::<_, _, MAX_CURRENT_ROWS>")]
    rows: Vec<(Output, i64)>,
}

mod identity {
    use super::*;
    pub fn serialize<S: serde::Serializer>(q: &ApplicationQuery, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_u8(q.id())
    }
    pub fn deserialize<'de, D: serde::Deserializer<'de>>(
        d: D,
    ) -> Result<ApplicationQuery, D::Error> {
        ApplicationQuery::from_id(u8::deserialize(d)?)
            .ok_or_else(|| serde::de::Error::custom("unknown application definition"))
    }
}

impl Application {
    pub(in crate::native) fn absent(query: ApplicationQuery) -> Self {
        Self {
            query,
            rows: Vec::new(),
        }
    }

    pub(in crate::native) fn clear(&mut self) {
        self.rows.clear();
    }

    pub(in crate::native) fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    pub(in crate::native) fn cells(&self) -> Vec<(Vec<Value>, i64)> {
        self.rows.iter().map(|(r, w)| (r.cells(), *w)).collect()
    }

    // Remove the entire affected preimage before inserting final contributions.
    // Even with projected collisions, no intermediate bag exceeds one endpoint.
    fn emit(&mut self, row: Output, sign: i64) -> Outcome<()> {
        match self.rows.binary_search_by(|(key, _)| key.cmp(&row)) {
            Ok(i) => {
                let n = self.rows[i].1.checked_add(sign).ok_or("bag overflow")?;
                if n == 0 {
                    self.rows.remove(i);
                } else if (1..=32).contains(&n) {
                    self.rows[i].1 = n;
                } else {
                    return Err("invalid bag support".into());
                }
            }
            Err(i) if sign == 1 && self.rows.len() < MAX_CURRENT_ROWS => {
                self.rows.insert(i, (row, 1))
            }
            Err(_) => return Err("missing contribution or full result".into()),
        }
        Ok(())
    }

    fn contribute(
        &mut self,
        key: i64,
        region: Option<&str>,
        amounts: impl Iterator<Item = i64>,
        sign: i64,
    ) -> Outcome<()> {
        let nullable = (key != 0).then_some(key);
        let mut present = false;
        let mut min = None::<i64>;
        let mut max = None::<i64>;
        for amount in amounts {
            present = true;
            match self.query {
                Left | NullableLeft => {
                    if let Some(region) = region {
                        self.emit(Output::Customer(key, region.to_owned(), Some(amount)), sign)?;
                    }
                }
                Grouped | Scalar if amount != 0 => {
                    min = Some(min.map_or(amount, |v| v.min(amount)));
                    max = Some(max.map_or(amount, |v| v.max(amount)));
                }
                _ => {}
            }
        }
        match self.query {
            Left | NullableLeft if !present => {
                if let Some(region) = region {
                    self.emit(Output::Customer(key, region.to_owned(), None), sign)?;
                }
            }
            Semi | Anti if present == (self.query == Semi) => {
                if let Some(region) = region {
                    self.emit(Output::Region(region.to_owned()), sign)?;
                }
            }
            Distinct if present => self.emit(Output::Key(nullable), sign)?,
            Grouped if present => self.emit(Output::Group(nullable, min, max), sign)?,
            Scalar => self.emit(Output::Pair(min, max), sign)?,
            _ => {}
        }
        Ok(())
    }

    fn matches(&self, key: i64) -> bool {
        key != 0 || !matches!(self.query, NullableLeft | Semi | Anti)
    }

    // Reconstruct from canonical images without using the live index or affected-key set.
    pub(in crate::native) fn verify<'a>(
        &self,
        rows: impl Iterator<Item = &'a Row> + Clone,
    ) -> Outcome<()> {
        let mut expected = Self::absent(self.query);
        let mut seen = BTreeSet::new();
        if self.query == Scalar {
            expected.contribute(0, None, rows.filter_map(order_amount), 1)?;
        } else {
            for row in rows.clone() {
                let (key, region) = match (row, self.query) {
                    (Row::C(id, r), Left | NullableLeft | Semi | Anti) => (*id, Some(r.as_str())),
                    (Row::O(_, id, _), Distinct | Grouped) if seen.insert(*id) => (*id, None),
                    _ => continue,
                };
                let amounts = rows.clone().filter_map(|row| match row {
                    Row::O(_, id, a) if *id == key && self.matches(key) => Some(*a),
                    _ => None,
                });
                expected.contribute(key, region, amounts, 1)?;
            }
        }
        if *self != expected {
            return Err("application result differs from reconstruction".into());
        }
        Ok(())
    }

    pub(super) fn endpoint(
        &mut self,
        source: &View,
        keys: &BTreeSet<i64>,
        sign: i64,
        access: &mut Access,
    ) -> Outcome<()> {
        if self.query == Scalar {
            if let Some(index) = &source.order_index {
                // NULLIF excludes exactly one possible bucket, even with duplicate zeros.
                access.probes = access.probes.checked_add(2).ok_or("index probes")?;
                let mut amounts = index.keys().copied().filter(|a| *a != 0);
                let min = amounts.next();
                let max = amounts.next_back().or(min);
                return self.emit(Output::Pair(min, max), sign);
            }
            access.visits = access
                .visits
                .checked_add(source.images.len())
                .ok_or("scan visits")?;
            return self.contribute(
                0,
                None,
                source.images.values().filter_map(order_amount),
                sign,
            );
        }
        for &key in keys {
            access.probes = access.probes.checked_add(1).ok_or("customer probes")?;
            let region = match source.images.get(&customer_key(key)) {
                Some(Row::C(_, r)) => Some(r.as_str()),
                _ => None,
            };
            if !self.matches(key) {
                self.contribute(key, region, std::iter::empty(), sign)?;
            } else if let Some(index) = &source.order_index {
                let ids = index.get(&key);
                let visits = ids.map_or(0, BTreeSet::len);
                access.probes = access
                    .probes
                    .checked_add(1)
                    .and_then(|v| v.checked_add(visits))
                    .ok_or("order probes")?;
                access.visits = access.visits.checked_add(visits).ok_or("order visits")?;
                let mut amounts = Vec::with_capacity(visits);
                for &id in ids.into_iter().flatten() {
                    let Some(Row::O(_, customer, amount)) = source.images.get(&order_key(id))
                    else {
                        return Err("missing indexed order".into());
                    };
                    if *customer != key {
                        return Err("wrong indexed customer".into());
                    }
                    amounts.push(*amount);
                }
                self.contribute(key, region, amounts.into_iter(), sign)?;
            } else {
                access.visits = access
                    .visits
                    .checked_add(source.images.len())
                    .ok_or("scan visits")?;
                let amounts = source.images.values().filter_map(|r| match r {
                    Row::O(_, k, a) if *k == key => Some(*a),
                    _ => None,
                });
                self.contribute(key, region, amounts, sign)?;
            }
        }
        Ok(())
    }
}

fn order_amount(row: &Row) -> Option<i64> {
    match row {
        Row::O(_, _, amount) => Some(*amount),
        _ => None,
    }
}

impl View {
    pub(in crate::native) fn query(&self) -> Option<ApplicationQuery> {
        self.app.as_ref().map(|a| a.query)
    }
    pub(in crate::native) fn bound(plan: Plan, query: Option<ApplicationQuery>) -> Self {
        match query {
            Some(q) => Self::application(plan, q),
            None => Self::new(plan),
        }
    }

    pub(in crate::native) fn application(plan: Plan, query: ApplicationQuery) -> Self {
        let mut app = Application::absent(query);
        if query == Scalar {
            app.rows.push((Output::Pair(None, None), 1));
        }
        Self {
            app: Some(app),
            ..Self::new(plan)
        }
    }

    #[cfg(test)]
    pub(super) fn application_rows(&self) -> Vec<(Vec<Value>, i64)> {
        self.app.as_ref().unwrap().cells()
    }
}
