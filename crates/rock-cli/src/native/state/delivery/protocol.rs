use super::*;
use crate::native::delivery_key;
use ring::hmac;
use std::fmt::Write;

// The owner has already authenticated this slot. Recheck grants and identity at selection.
struct Session<'a> {
    delivery: &'a Delivery,
    source: &'a str,
    index: usize,
    slot: Slot,
    sealed: bool,
    format: crate::native::NativeFormat,
}

fn error(message: &str) -> Value {
    json!({"error":message})
}

impl Session<'_> {
    fn binding(&self) -> Outcome<String> {
        let d = self.delivery;
        let domain = match self.format {
            crate::native::NativeFormat::Legacy => "ms140-v2/application/v1",
            crate::native::NativeFormat::Ms146 => "ms146-v1/application/v1",
            crate::native::NativeFormat::Ms147 => "ms147-v1/application/v1",
        };
        let bytes = to_vec(&(
            domain,
            &d.installation,
            self.source,
            d.target,
            d.query,
            self.index,
            d.grants[self.index].revision,
            self.slot.generation,
            self.slot.selected,
            d.head()?.logical,
        ))?;
        let tag = hmac::sign(delivery_key()?, &bytes);
        // SnapshotBegin must identify the output schema before any row is decoded.
        let mut binding = match d.target {
            Target::Sales => String::from("v1.sales."),
            Target::Group => String::from("v1.orders-balances."),
            Target::View => format!("v1.view.{}.", d.query),
        };
        for b in tag.as_ref() {
            write!(binding, "{b:02x}")?;
        }
        Ok(binding)
    }
    fn message(&self, v: &Version, stage: u8) -> Outcome<Vec<u8>> {
        let domain = match self.format {
            crate::native::NativeFormat::Legacy => "ms140-v2/cursor/v1",
            crate::native::NativeFormat::Ms146 => "ms146-v1/cursor/v1",
            crate::native::NativeFormat::Ms147 => "ms147-v1/cursor/v1",
        };
        Ok(to_vec(&(
            domain,
            self.binding()?,
            v.physical,
            v.mapping,
            v.delivery_sequence,
            v.parent,
            v.cut,
            v.xid,
            stage,
        ))?)
    }
    fn token(&self, v: &Version, stage: u8) -> Outcome<String> {
        let tag = hmac::sign(delivery_key()?, &self.message(v, stage)?);
        let mut token = String::with_capacity(65);
        token.push(char::from(stage));
        for byte in tag.as_ref() {
            write!(token, "{byte:02x}")?;
        }
        Ok(token)
    }
    fn matches(&self, token: &str, v: &Version, stage: u8) -> Outcome<bool> {
        if token.len() != 65 || token.as_bytes()[0] != stage || !token.is_ascii() {
            return Ok(false);
        }
        let mut bytes = [0u8; 32];
        for (i, b) in bytes.iter_mut().enumerate() {
            let start = 1 + 2 * i;
            let pair = &token[start..start + 2];
            if !pair
                .bytes()
                .all(|c| c.is_ascii_digit() || matches!(c, b'a'..=b'f'))
            {
                return Ok(false);
            }
            *b = u8::from_str_radix(pair, 16)?;
        }
        Ok(hmac::verify(delivery_key()?, &self.message(v, stage)?, &bytes).is_ok())
    }
    fn pull(&self, token: &str) -> Outcome<Value> {
        let s = self.slot;
        let snapshot = s.status == Status::Snapshot;
        let previous = self.delivery.find(s.cursor)?;
        let start = self.matches(token, previous, if snapshot { b'h' } else { b'e' })?;
        if !snapshot && self.delivery.head()?.delivery_sequence == s.cursor {
            return Ok(if start {
                json!({"status":if self.sealed{"end"}else{"current"}})
            } else {
                error("invalid cursor")
            });
        }
        let v = if snapshot {
            previous
        } else {
            self.delivery.find(Position(
                s.cursor.0.checked_add(1).ok_or("cursor overflow")?,
            ))?
        };
        let (kind, ordinal, member, page, last, next) = if start {
            ("begin", 0, None, json!([]), false, b'A')
        } else {
            let Some(&stage @ b'A'..=b'J') = token.as_bytes().first() else {
                return Ok(error("invalid frame"));
            };
            if !self.matches(token, v, stage)? {
                return Ok(error("invalid frame"));
            }
            let ordinal = 1 + usize::from(stage - b'A');
            match v
                .rows
                .page((!snapshot).then_some(&previous.rows), ordinal)?
            {
                Some((member, rows, last)) => {
                    ("rows", ordinal, Some(member), rows, last, stage + 1)
                }
                None => ("end", ordinal, None, json!([]), false, b'e'),
            }
        };
        Ok(
            json!({"kind":kind,"snapshot":snapshot,"sequence":v.delivery_sequence,"cut":v.cut,
            "xid":v.xid,"ordinal":ordinal,"rows":page,"token":self.token(v,next)?,
            "binding":self.binding()?,"member":member,"last":last}),
        )
    }

    fn outcome(&self, action: Action, token: Option<&str>) -> Outcome<Value> {
        match action {
            Action::Register | Action::Acquire => Ok(
                json!({"status":"registered","generation":self.slot.generation,"binding":self.binding()?,
                "token":self.token(self.delivery.find(self.slot.selected)?,b'h')?}),
            ),
            Action::Ack
                if self.matches(
                    token.unwrap_or_default(),
                    self.delivery.find(self.slot.cursor)?,
                    b'e',
                )? =>
            {
                Ok(json!({"status":"acked"}))
            }
            Action::Cancel => Ok(json!({"status":"cancelled"})),
            Action::Renew => Ok(json!({"status":"renewed"})),
            _ => Ok(error("invalid acknowledgement")),
        }
    }
}

impl State {
    #[cfg(test)]
    pub(in crate::native) fn delivery_request(
        &mut self,
        cmd: &str,
        ms: u64,
    ) -> Outcome<(Value, bool)> {
        self.delivery_request_at(cmd, ms, false)
    }

    pub(in crate::native) fn delivery_request_at(
        &mut self,
        cmd: &str,
        ms: u64,
        immutable: bool,
    ) -> Outcome<(Value, bool)> {
        let reject = |message: &str| Ok((error(message), false));
        if cmd.starts_with("grant ") {
            return self.grant_request(cmd, ms);
        }
        if cmd.len() > 2048 {
            return reject("delivery unavailable");
        }
        if let Some((op @ ("protect" | "protected" | "release"), arg)) = cmd.split_once(' ') {
            if self.pending() && op != "protected" {
                return reject("build pending");
            }
            return self.pin_request(op, arg, ms);
        }
        let mut parts = cmd.split(' ');
        let (Some("sub"), Some(index), Some(generation), Some(request), Some(operation)) = (
            parts.next(),
            parts.next(),
            parts.next(),
            parts.next(),
            parts.next(),
        ) else {
            return reject("invalid request");
        };
        let (Ok(index), Ok(generation), Ok(request)) = (
            index.parse::<usize>(),
            generation.parse::<u64>(),
            request.parse::<u64>(),
        ) else {
            return reject("invalid identity");
        };
        let token = parts.next();
        if parts.next().is_some()
            || token.is_some_and(|t| t.is_empty() || t.len() > 1024)
            || token.is_some() != matches!(operation, "pull" | "ack")
        {
            return reject("invalid token");
        }
        let d = self.delivery.as_ref().ok_or("missing delivery")?;
        if ms < d.ms {
            return Err("delivery clock regression".into());
        }
        let Some(&old) = d.slots.get(index) else {
            return reject("invalid identity");
        };
        if !d.grants[index].validate(d.target, true) {
            return reject("denied");
        }
        let action = match operation {
            "register" if immutable => Action::Acquire,
            "register" => Action::Register,
            "ack" => Action::Ack,
            "renew" if immutable => return reject("renew unsupported"),
            "renew" => Action::Renew,
            "cancel" => Action::Cancel,
            "pull" | "status" if request == 0 => Action::None,
            _ => return reject("invalid operation"),
        };
        let acquiring = matches!(action, Action::Register | Action::Acquire);
        let retry = request != 0
            && old.request.0 == request
            && (old.action == action
                || action == Action::Acquire && old.action == Action::Register);
        if (if retry && acquiring {
            generation.checked_add(1)
        } else {
            Some(generation)
        }) != Some(old.generation.0)
            || old.status == Status::Revoked && (!acquiring || retry)
        {
            return reject("invalid identity");
        }
        let expired = old.status == Status::Expired
            || old.live()
                && if immutable {
                    !self.subscription_grants.valid(index, old.generation.0)
                } else {
                    old.expired(ms)
                };
        // A signed End receipt can finish exactly one already offered unit
        // while the durable slot still protects it. It confers no frame access.
        let completing = immutable && action == Action::Ack && old.live();
        if expired && !completing && (!acquiring || retry) {
            let mut result = json!({
                "error": "RS_CURSOR_EXPIRED", "sqlstate": "55000",
                "last": old.acknowledged.then_some(old.cursor),
                "earliest": d.history.first().map(|v| v.delivery_sequence),
                "resnapshot": true,
            });
            // Resolve a lost reply without guessing the next registration request.
            if operation == "status" || immutable && retry && acquiring {
                result["generation"] = json!(old.generation);
                result["request"] = json!(old.request);
            }
            return Ok((result, false));
        }
        if operation == "status" {
            return Ok((
                json!({"status":old.status,"generation":old.generation,"request":old.request,
            "last":old.acknowledged.then_some(old.cursor)}),
                false,
            ));
        }
        let session = Session {
            delivery: d,
            source: self.binding_source().ok_or("missing source")?,
            index,
            slot: old,
            sealed: self.target_sealed(),
            format: self.format()?,
        };
        if action == Action::None {
            if !old.live() {
                return reject("inactive");
            }
            return Ok((session.pull(token.unwrap_or_default())?, false));
        }
        if retry {
            return Ok((session.outcome(action, token)?, false));
        }
        if old.request.0.checked_add(1) != Some(request) {
            return reject("invalid request sequence");
        }
        if self.pending() && (acquiring || action == Action::Renew) {
            return reject("build pending");
        }
        if action == Action::Acquire {
            if !self.subscription_grants.reliable() {
                return reject("subscription clock unavailable");
            }
            if old.live() && !expired {
                return reject("invalid transition");
            }
        }
        if (self.target_sealed() && acquiring) || (old.status == Status::Vacant && !acquiring) {
            return reject("inactive");
        }
        let upper = d.head()?.delivery_sequence;
        let throttle = match action {
            Action::Register | Action::Acquire
                if old.generation.0 != 0 && (!old.live() || expired) =>
            {
                Some(old.created)
            }
            Action::Renew if old.renewed != 0 && old.live() => Some(old.renewed),
            _ => None,
        };
        if let Some(last) = throttle {
            let until = last.checked_add(5000).ok_or("invalid throttle deadline")?;
            if ms < until {
                return Ok((json!({"error":"throttled","retry_at_ms":until}), false));
            }
        }
        let Some(next) = old.transition(action, upper, ms, immutable) else {
            return reject("invalid transition");
        };
        let result = Session {
            slot: next,
            ..session
        }
        .outcome(action, token)?;
        if result.get("error").is_some() {
            return Ok((result, false));
        }
        if self.pending() {
            // Validated against this exact slot, position and end token. No effect yet.
            return Ok((
                json!({"status":"pending","slot":index,"terminal":action!=Action::Ack}),
                false,
            ));
        }
        let keep_receipts = self.ms147();
        let d = self.delivery.as_mut().ok_or("missing delivery")?;
        d.revision = d
            .revision
            .checked_add(1)
            .ok_or("delivery revision overflow")?;
        d.slots[index] = next;
        d.trim(ms, upper, keep_receipts)?;
        Ok((result, true))
    }
}
