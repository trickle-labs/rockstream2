//! Authenticate the enclosing source, outcomes, lifecycle revision,
//! delivery obligations and external row counts together.
use super::{Outcome, State, to_vec};
use crate::native::delivery_key;
use ring::hmac;
use serde::Serialize;

#[derive(Serialize)]
struct Sealed<'a> {
    #[serde(flatten)]
    head: &'a State,
    seal: [u8; 32],
}

// Keep the codec inside its reserved storage, including malformed input.
// A conforming head fits by construction. Reject an oversized encoding
// at the first excess byte without growing the output buffer.
fn bounded_json(value: &impl Serialize, capacity: usize, prefix: &[u8]) -> Outcome<Vec<u8>> {
    use std::io::Write;
    struct Limited {
        bytes: Vec<u8>,
        limit: usize,
    }
    impl Write for Limited {
        fn write(&mut self, part: &[u8]) -> std::io::Result<usize> {
            if part.len() > self.limit - self.bytes.len() {
                return Err(std::io::Error::other("delivery head capacity"));
            }
            self.bytes.extend_from_slice(part);
            Ok(part.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut dest = Limited {
        bytes: Vec::with_capacity(capacity),
        limit: capacity,
    };
    dest.write_all(prefix)?;
    serde_json::to_writer(&mut dest, value)?;
    Ok(dest.bytes)
}

const DOMAIN: &[u8] = b"rockstream/ms140/head/v2\0";
const MS146_DOMAIN: &[u8] = b"rockstream/ms146/head/v1\0";
const MS147_DOMAIN: &[u8] = b"rockstream/ms147/head/v1\0";
const DATA: usize = 52 << 10;
pub(super) const DELIVERY: usize = 5 * 8192 + 4096 - 160;

impl State {
    pub(in crate::native) fn delivering(&self) -> bool {
        self.delivery.is_some()
    }

    fn seal_domain(&self) -> &'static [u8] {
        if self.ms147() {
            MS147_DOMAIN
        } else if self.ms146() {
            MS146_DOMAIN
        } else {
            DOMAIN
        }
    }

    fn authenticated_bytes(&self, sizes: [usize; 3]) -> Outcome<Vec<u8>> {
        let delivery = self.delivery.as_ref().ok_or("missing delivery record")?;
        let record = bounded_json(delivery, DELIVERY, &[])?.len();
        let domain = self.seal_domain();
        bounded_json(&(self, sizes), DATA + record + domain.len(), domain)
    }

    pub(in crate::native) fn encode_head(&self) -> Outcome<Vec<u8>> {
        let sizes = self.counts();
        if !self.delivering() {
            return Ok(to_vec(&(self, sizes))?);
        }
        let tag = hmac::sign(delivery_key()?, &self.authenticated_bytes(sizes)?);
        let sealed = Sealed {
            head: self,
            seal: tag.as_ref().try_into()?,
        };
        bounded_json(&(sealed, sizes), self.head_limit(), &[])
    }

    pub(in crate::native) fn verify_seal(&mut self, sizes: [usize; 3]) -> Outcome<()> {
        match (self.delivering(), self.seal.take()) {
            (false, None) => Ok(()),
            (true, Some(tag)) => {
                hmac::verify(delivery_key()?, &self.authenticated_bytes(sizes)?, &tag)
                    .map_err(|_| "unverified delivery head".into())
            }
            _ => Err("wrong delivery seal".into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn codec_exact_fit_and_one_over() -> Outcome<()> {
        assert_eq!(bounded_json(&"n", 4, b"p")?, br#"p"n""#);
        let err = bounded_json(&"n", 3, b"p").unwrap_err().to_string();
        assert!(err.contains("delivery head capacity"), "unexpected: {err}");
        assert!(bounded_json(&"\n", 4, b"p").is_err());
        Ok(())
    }

    #[test]
    fn delivery_seal_covers_the_enclosing_head_and_counts() -> Outcome<()> {
        crate::native::subscription::test_key();
        let mut state = State::new_overlap("fixture".into(), 5);
        state.init_application(rock_sql::ApplicationQuery::Left);
        state.init_delivery("test")?;
        let encoded = state.encode_head()?;
        let decode = || serde_json::from_slice::<(State, [usize; 3])>(&encoded);
        let (mut valid, sizes) = decode()?;
        assert_eq!(to_vec(&(&valid, sizes))?, encoded);
        valid.verify_seal(sizes)?;
        assert_eq!(valid.encode_head()?, encoded);
        let (mut wrong, _) = decode()?;
        wrong.cut = super::super::SourceEnd(123);
        assert!(wrong.verify_seal(sizes).is_err());
        let (mut wrong, _) = decode()?;
        assert!(wrong.verify_seal([1, 0, 0]).is_err());
        let (mut wrong, _) = decode()?;
        wrong.seal = None;
        assert!(wrong.verify_seal(sizes).is_err());
        let (mut legacy, _) = decode()?;
        legacy.delivery = None;
        assert!(legacy.verify_seal(sizes).is_err());
        Ok(())
    }
}
