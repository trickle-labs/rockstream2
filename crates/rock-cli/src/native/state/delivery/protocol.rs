use super::*;
use crate::native::delivery_key;
use ring::hmac;
use std::fmt::Write;

// The owner provides the principal index on this private fixture channel.
// Installation, fixed sales schema/plan/grant, source, slot generation and
// boundary are implicit in the MAC. No token can locate or select a cut.
struct Session<'a> {
    delivery: &'a Delivery,
    source: &'a str,
    index: usize,
    slot: Slot,
}

fn error(message: &str) -> Value {
    json!({"error":message})
}

impl Session<'_> {
    fn message(&self, v: &Version, stage: u8) -> Outcome<Vec<u8>> {
        Ok(to_vec(&(
            "ms140-v1/left/sales/v1",
            &self.delivery.installation,
            self.source,
            self.index,
            self.slot.generation,
            self.slot.selected,
            v.delivery_sequence,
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
                json!({"status":"current"})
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
        let mut rows = Vec::with_capacity(32);
        if !snapshot {
            for r in &previous.rows {
                if v.rows.binary_search(r).is_err() {
                    rows.push((&r.0, r.1, &r.2, -1))
                }
            }
        }
        for r in &v.rows {
            if snapshot || previous.rows.binary_search(r).is_err() {
                rows.push((&r.0, r.1, &r.2, 1))
            }
        }
        rows.sort_unstable();
        let end = 1 + rows.len().div_ceil(8).max(1);
        let ordinal = if start {
            0
        } else {
            let Some(&stage @ b'1'..=b'5') = token.as_bytes().first() else {
                return Ok(error("invalid frame"));
            };
            let index = usize::from(stage - b'0');
            if index > end || !self.matches(token, v, stage)? {
                return Ok(error("invalid frame"));
            }
            index
        };
        let (kind, page, next) = if ordinal == end {
            ("end", &rows[..0], b'e')
        } else if ordinal == 0 {
            ("begin", &rows[..0], b'1')
        } else {
            (
                "rows",
                &rows[(ordinal - 1) * 8..(ordinal * 8).min(rows.len())],
                b'1' + u8::try_from(ordinal)?,
            )
        };
        Ok(
            json!({"kind":kind,"snapshot":snapshot,"sequence":v.delivery_sequence,"cut":v.cut,
            "xid":v.xid,"ordinal":ordinal,"rows":page,"token":self.token(v,next)?}),
        )
    }

    fn outcome(&self, action: Action, token: Option<&str>) -> Outcome<Value> {
        match action {
            Action::Register => Ok(
                json!({"status":"registered","generation":self.slot.generation,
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
            Action::Revoke => Ok(json!({"status":"revoked"})),
            Action::Renew => Ok(json!({"status":"renewed"})),
            _ => Ok(error("invalid acknowledgement")),
        }
    }
}

impl State {
    pub(in crate::native) fn delivery_request(
        &mut self,
        cmd: &str,
        ms: u64,
    ) -> Outcome<(Value, bool)> {
        let reject = |message: &str| Ok((error(message), false));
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
        let action = match operation {
            "register" => Action::Register,
            "ack" => Action::Ack,
            "renew" => Action::Renew,
            "cancel" => Action::Cancel,
            "revoke" => Action::Revoke,
            "pull" if request == 0 => Action::None,
            _ => return reject("invalid operation"),
        };
        let retry = request != 0 && old.request.0 == request && old.action == action;
        if (if retry && action == Action::Register {
            generation.checked_add(1)
        } else {
            Some(generation)
        }) != Some(old.generation.0)
            || old.status == Status::Revoked && !retry
        {
            return reject("invalid identity");
        }
        let expired = old.status == Status::Expired || old.live() && old.expired(ms);
        if expired && (action != Action::Register || retry) {
            return reject("RS_CURSOR_EXPIRED");
        }
        let session = Session {
            delivery: d,
            source: self.binding_source().ok_or("missing source")?,
            index,
            slot: old,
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
        if self.pending() && matches!(action, Action::Register | Action::Renew) {
            return reject("build pending");
        }
        let upper = d.head()?.delivery_sequence;
        let Some(next) = old.transition(action, upper, ms) else {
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
        let d = self.delivery.as_mut().ok_or("missing delivery")?;
        d.revision = d
            .revision
            .checked_add(1)
            .ok_or("delivery revision overflow")?;
        d.slots[index] = next;
        d.trim(ms, upper)?;
        Ok((result, true))
    }
}
