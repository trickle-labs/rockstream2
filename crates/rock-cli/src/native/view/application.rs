//! A selected result plus the fixed definition used to reconstruct it.
//! All support lives in the view's complete keyed images, including unmatched orders.
use super::*;
use rock_core::{NumericInteger, scaled_numeric::ScaledNumeric};
use rock_sql::ApplicationQuery::{self, *};
use serde_json::{Value, json};

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
enum Output {
    Customer(i64, String, Option<i64>),
    Region(String),
    Key(Option<i64>),
    Group(Option<i64>, Option<i64>, Option<i64>),
    Pair(Option<i64>, Option<i64>),
    RegionalSales(String, i64, i64, i64),
    RegionalAvg(String, String),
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
            Self::RegionalSales(region, count, low, high) => {
                vec![
                    json!(region),
                    json!(count),
                    json!(join_i128(*low, *high).to_string()),
                ]
            }
            Self::RegionalAvg(region, value) => vec![json!(region), json!(value)],
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DeliveryApplication {
    #[serde(with = "identity")]
    query: ApplicationQuery,
    #[serde(deserialize_with = "crate::native::state::bounded_sequence::<_, _, MAX_CURRENT_ROWS>")]
    rows: Vec<(Output, i64)>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::native) struct Application {
    #[serde(with = "identity")]
    pub(in crate::native) query: ApplicationQuery,
    #[serde(deserialize_with = "crate::native::state::bounded_sequence::<_, _, MAX_CURRENT_ROWS>")]
    rows: Vec<(Output, i64)>,
    #[serde(
        default,
        deserialize_with = "crate::native::state::bounded_region_map::<_, _, MAX_CURRENT_ROWS>",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    totals: BTreeMap<String, (i128, i64)>,
}

mod identity {
    use super::*;
    pub fn serialize<S: serde::Serializer>(q: &ApplicationQuery, s: S) -> Result<S::Ok, S::Error> {
        // The original ID space remains closed, even inside legacy heads.
        s.serialize_u8(match q.id() {
            n @ 8..=10 => n | 0x80,
            n => n,
        })
    }
    pub fn deserialize<'de, D: serde::Deserializer<'de>>(
        d: D,
    ) -> Result<ApplicationQuery, D::Error> {
        match u8::deserialize(d)? {
            n @ 136..=138 => ApplicationQuery::from_ms140_id(n & 0x7f),
            n => ApplicationQuery::from_id(n),
        }
        .ok_or_else(|| serde::de::Error::custom("unknown application definition"))
    }
}

impl Application {
    pub(in crate::native) fn deserialize_output<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Self, D::Error> {
        let output = DeliveryApplication::deserialize(deserializer)?;
        Ok(Self {
            query: output.query,
            rows: output.rows,
            totals: BTreeMap::new(),
        })
    }

    pub(in crate::native) fn absent(query: ApplicationQuery) -> Self {
        Self {
            query,
            rows: Vec::new(),
            totals: BTreeMap::new(),
        }
    }

    pub(in crate::native) fn output_copy(&self) -> Self {
        Self {
            query: self.query,
            rows: self.rows.clone(),
            totals: BTreeMap::new(),
        }
    }
    pub(in crate::native) fn output_only(&self) -> bool {
        self.totals.is_empty()
    }

    pub(in crate::native) fn clear(&mut self) {
        self.rows.clear();
        self.totals.clear();
    }

    pub(in crate::native) fn is_empty(&self) -> bool {
        self.rows.is_empty() && self.totals.is_empty()
    }

    #[cfg(test)]
    pub(super) fn fill_rows_to_limit(&mut self) {
        let mut i = 100usize;
        while self.rows.len() < MAX_CURRENT_ROWS {
            self.rows.push((Output::Region(format!("F{i}")), 1));
            i += 1;
        }
        self.rows.sort_by(|a, b| a.0.cmp(&b.0));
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

    fn regional_output(&self, region: &str, sum: i128, count: i64) -> Outcome<Output> {
        match self.query {
            RegionalSales => {
                let (low, high) = split_i128(sum);
                Ok(Output::RegionalSales(region.to_owned(), count, low, high))
            }
            RegionalAvg => Ok(Output::RegionalAvg(
                region.to_owned(),
                postgres_numeric_average(sum, count)?,
            )),
            _ => Err("not a regional aggregate".into()),
        }
    }

    fn update_region(&mut self, region: &str, count_delta: i64, sum_delta: i128) -> Outcome<()> {
        let (old_sum, old_count) = self.totals.get(region).copied().unwrap_or((0, 0));
        let next_count = old_count
            .checked_add(count_delta)
            .ok_or("regional count overflow")?;
        let next_sum = old_sum
            .checked_add(sum_delta)
            .ok_or("regional sum overflow")?;
        if next_count < 0 || next_count > MAX_CURRENT_ROWS as i64 {
            return Err("invalid regional support".into());
        }
        let old = if old_count == 0 {
            None
        } else {
            Some(self.regional_output(region, old_sum, old_count)?)
        };
        let next = if next_count == 0 {
            if next_sum != 0 {
                return Err("nonzero empty regional sum".into());
            }
            None
        } else {
            Some(self.regional_output(region, next_sum, next_count)?)
        };
        if let Some(old) = old {
            self.emit(old, -1)?;
        }
        if next_count == 0 {
            self.totals.remove(region);
        } else {
            self.totals
                .insert(region.to_owned(), (next_sum, next_count));
        }
        if let Some(next) = next {
            self.emit(next, 1)?;
        }
        Ok(())
    }

    fn regional_endpoint(
        &mut self,
        source: &View,
        keys: &BTreeSet<i64>,
        sign: i64,
        access: &mut Access,
    ) -> Outcome<()> {
        for &key in keys {
            access.probes = access.probes.checked_add(1).ok_or("customer probes")?;
            let Some(Row::C(_, region)) = source.images.get(&customer_key(key)) else {
                continue;
            };
            let (mut count, mut sum) = (0i64, 0i128);
            if let Some(index) = &source.order_index {
                let ids = index.get(&key);
                let visits = ids.map_or(0, BTreeSet::len);
                access.probes = access
                    .probes
                    .checked_add(1)
                    .and_then(|v| v.checked_add(visits))
                    .ok_or("order probes")?;
                access.visits = access.visits.checked_add(visits).ok_or("order visits")?;
                for &id in ids.into_iter().flatten() {
                    let Some(Row::O(_, customer, amount)) = source.images.get(&order_key(id))
                    else {
                        return Err("missing indexed order".into());
                    };
                    if *customer != key {
                        return Err("wrong indexed customer".into());
                    }
                    count = count.checked_add(1).ok_or("regional count overflow")?;
                    sum = sum
                        .checked_add(i128::from(*amount))
                        .ok_or("regional sum overflow")?;
                }
            } else {
                access.visits = access
                    .visits
                    .checked_add(source.images.len())
                    .ok_or("scan visits")?;
                for row in source.images.values() {
                    if let Row::O(_, customer, amount) = row
                        && *customer == key
                    {
                        count = count.checked_add(1).ok_or("regional count overflow")?;
                        sum = sum
                            .checked_add(i128::from(*amount))
                            .ok_or("regional sum overflow")?;
                    }
                }
            }
            if count != 0 {
                self.update_region(
                    region,
                    count.checked_mul(sign).ok_or("regional count overflow")?,
                    sum.checked_mul(i128::from(sign))
                        .ok_or("regional sum overflow")?,
                )?;
            }
        }
        Ok(())
    }

    pub(in crate::native) fn not_in_flags(
        source: &View,
        access: &mut Access,
    ) -> Outcome<(bool, bool)> {
        if let Some(index) = &source.order_index {
            access.probes = access.probes.checked_add(1).ok_or("NOT IN null probe")?;
            Ok((
                !index.is_empty(),
                index.get(&0).is_some_and(|ids| !ids.is_empty()),
            ))
        } else {
            let mut has_orders = false;
            let mut has_null = false;
            access.visits = access
                .visits
                .checked_add(source.images.len())
                .ok_or("NOT IN scan visits")?;
            for row in source.images.values() {
                if let Row::O(_, customer, _) = row {
                    has_orders = true;
                    has_null |= *customer == 0;
                }
            }
            Ok((has_orders, has_null))
        }
    }

    fn not_in_endpoint(
        &mut self,
        source: &View,
        keys: &BTreeSet<i64>,
        sign: i64,
        access: &mut Access,
    ) -> Outcome<()> {
        let (has_orders, has_null) = Self::not_in_flags(source, access)?;
        let mut scanned_keys = BTreeSet::new();
        if source.order_index.is_none() {
            access.visits = access
                .visits
                .checked_add(source.images.len())
                .ok_or("NOT IN scan visits")?;
            scanned_keys.extend(source.images.values().filter_map(|row| match row {
                Row::O(_, customer, _) => Some(*customer),
                Row::C(..) => None,
            }));
        }
        for &key in keys {
            access.probes = access
                .probes
                .checked_add(1)
                .ok_or("NOT IN customer probe")?;
            let Some(Row::C(_, region)) = source.images.get(&customer_key(key)) else {
                continue;
            };
            let present = if !has_orders {
                true
            } else if key == 0 || has_null {
                false
            } else if let Some(index) = &source.order_index {
                access.probes = access.probes.checked_add(1).ok_or("NOT IN key probe")?;
                index.get(&key).is_none_or(BTreeSet::is_empty)
            } else {
                access.probes = access.probes.checked_add(1).ok_or("NOT IN key probe")?;
                !scanned_keys.contains(&key)
            };
            if present {
                self.emit(Output::Region(region.clone()), sign)?;
            }
        }
        Ok(())
    }

    // Reconstruct from canonical images without using the live index or affected-key set.
    pub(in crate::native) fn verify<'a>(
        &self,
        rows: impl Iterator<Item = &'a Row> + Clone,
    ) -> Outcome<()> {
        self.verify_profile(rows, MAX_CURRENT_ROWS)
    }

    pub(in crate::native) fn verify_profile<'a>(
        &self,
        rows: impl Iterator<Item = &'a Row> + Clone,
        row_limit: usize,
    ) -> Outcome<()> {
        let mut expected = Self::absent(self.query);
        let row_limit_with_sentinel = row_limit
            .checked_add(1)
            .ok_or("application verification row limit")?;
        if matches!(self.query, RegionalSales | RegionalAvg) {
            let rows = rows.take(row_limit_with_sentinel).collect::<Vec<_>>();
            if rows.len() > row_limit {
                return Err("application verification row limit".into());
            }
            for row in &rows {
                let Row::C(customer, region) = row else {
                    continue;
                };
                for order in &rows {
                    if let Row::O(_, order_customer, amount) = order
                        && customer == order_customer
                    {
                        let (sum, count) = expected.totals.entry(region.clone()).or_default();
                        *sum = sum
                            .checked_add(i128::from(*amount))
                            .ok_or("application verification sum overflow")?;
                        *count = count
                            .checked_add(1)
                            .ok_or("application verification count overflow")?;
                    }
                }
            }
            for (region, (sum, count)) in &expected.totals {
                expected
                    .rows
                    .push((expected.regional_output(region, *sum, *count)?, 1));
            }
            expected
                .rows
                .sort_by(|(left, _), (right, _)| left.cmp(right));
        } else if self.query == NotIn {
            let rows = rows.take(row_limit_with_sentinel).collect::<Vec<_>>();
            if rows.len() > row_limit {
                return Err("application verification row limit".into());
            }
            let right = rows
                .iter()
                .filter_map(|row| match row {
                    Row::O(_, customer, _) => Some(nullable_key(*customer)),
                    Row::C(..) => None,
                })
                .collect::<BTreeSet<_>>();
            let right_empty = right.is_empty();
            let has_null = right.contains(&None);
            for row in &rows {
                if let Row::C(customer, region) = row {
                    let left = nullable_key(*customer);
                    if right_empty || (left.is_some() && !has_null && !right.contains(&left)) {
                        expected.emit(Output::Region(region.clone()), 1)?;
                    }
                }
            }
        } else {
            let mut seen = BTreeSet::new();
            if self.query == Scalar {
                expected.contribute(0, None, rows.filter_map(order_amount), 1)?;
            } else {
                for row in rows.clone() {
                    let (key, region) = match (row, self.query) {
                        (Row::C(id, r), Left | NullableLeft | Semi | Anti) => {
                            (*id, Some(r.as_str()))
                        }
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
        if matches!(self.query, RegionalSales | RegionalAvg) {
            return self.regional_endpoint(source, keys, sign, access);
        }
        if self.query == NotIn {
            return self.not_in_endpoint(source, keys, sign, access);
        }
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

fn split_i128(value: i128) -> (i64, i64) {
    let bytes = value.to_le_bytes();
    let mut low = [0; 8];
    let mut high = [0; 8];
    low.copy_from_slice(&bytes[..8]);
    high.copy_from_slice(&bytes[8..]);
    (i64::from_le_bytes(low), i64::from_le_bytes(high))
}

fn join_i128(low: i64, high: i64) -> i128 {
    let mut bytes = [0; 16];
    bytes[..8].copy_from_slice(&low.to_le_bytes());
    bytes[8..].copy_from_slice(&high.to_le_bytes());
    i128::from_le_bytes(bytes)
}

fn nullable_key(id: i64) -> Option<i64> {
    (id != 0).then_some(id)
}

// Match PostgreSQL's NUMERIC AVG finalization for NUMERIC(18,2) cents.
// Source rows are bounded to 32, so the widened sum and scaled numerator fit i256.
fn postgres_numeric_average(sum_cents: i128, count: i64) -> Outcome<String> {
    if count <= 0 {
        return Err("invalid regional average count".into());
    }
    let negative = sum_cents < 0;
    let magnitude = NumericInteger::from(sum_cents)
        .checked_abs()
        .ok_or("regional average magnitude overflow")?;
    let denominator = NumericInteger::from(count);
    let (sum_weight, sum_leading) = leading_scaled(magnitude, 2)?;
    let (count_weight, count_leading) = leading_unscaled(denominator)?;
    let quotient_weight = sum_weight - count_weight - i32::from(sum_leading <= count_leading);
    let scale = (16 - 4 * quotient_weight).max(2).clamp(0, 1000);
    let shift = u32::try_from(scale - 2).map_err(|_| "regional average scale")?;
    let factor = NumericInteger::from(10)
        .checked_pow(shift)
        .ok_or("regional average factor overflow")?;
    let numerator = magnitude
        .checked_mul(factor)
        .ok_or("regional average numerator overflow")?;
    let (mut coefficient, remainder) = numerator
        .checked_div_rem(denominator)
        .ok_or("regional average division")?;
    if remainder
        .checked_mul(NumericInteger::from(2))
        .ok_or("regional average remainder overflow")?
        >= denominator
    {
        coefficient = coefficient
            .checked_add(NumericInteger::ONE)
            .ok_or("regional average rounding overflow")?;
    }
    if negative {
        coefficient = coefficient
            .checked_neg()
            .ok_or("regional average sign overflow")?;
    }
    ScaledNumeric::new(
        coefficient,
        i16::try_from(scale).map_err(|_| "regional average scale")?,
    )
    .map(|number| number.to_string())
    .ok_or_else(|| "regional average numeric overflow".into())
}

fn leading_unscaled(mut value: NumericInteger) -> Outcome<(i32, NumericInteger)> {
    let base = NumericInteger::from(10_000);
    let mut weight = 0;
    while value >= base {
        value = value.checked_div(base).ok_or("regional average divisor")?;
        weight += 1;
    }
    Ok((weight, value))
}

fn leading_scaled(value: NumericInteger, input_scale: i16) -> Outcome<(i32, NumericInteger)> {
    if value == NumericInteger::ZERO {
        return Ok((0, NumericInteger::ZERO));
    }
    let ten = NumericInteger::from(10);
    let mut digits = 1i32;
    let mut threshold = ten;
    while value >= threshold {
        digits += 1;
        threshold = threshold
            .checked_mul(ten)
            .ok_or("regional average digit overflow")?;
    }
    let exponent = digits - 1 - i32::from(input_scale);
    let leading = exponent.rem_euclid(4) + 1;
    let (weight, first) = if digits >= leading {
        let factor = ten
            .checked_pow(u32::try_from(digits - leading).map_err(|_| "regional average digit")?)
            .ok_or("regional average leading factor")?;
        (
            exponent.div_euclid(4),
            value
                .checked_div(factor)
                .ok_or("regional average leading division")?,
        )
    } else {
        let factor = ten
            .checked_pow(u32::try_from(leading - digits).map_err(|_| "regional average digit")?)
            .ok_or("regional average leading factor")?;
        (
            exponent.div_euclid(4),
            value
                .checked_mul(factor)
                .ok_or("regional average leading value")?,
        )
    };
    Ok((weight, first))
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
    pub(in crate::native) fn profile_application(
        plan: Plan,
        query: ApplicationQuery,
        rows: usize,
    ) -> Self {
        let mut view = Self::application(plan, query);
        view.profile_rows = rows;
        view
    }

    #[cfg(test)]
    pub(super) fn application_rows(&self) -> Vec<(Vec<Value>, i64)> {
        self.app.as_ref().unwrap().cells()
    }
}
