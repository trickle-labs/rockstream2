//! Bounded direct-write commands for the isolated MS-140 direct source.
use super::{
    Authority, BatchKind, Engine, Outcome, State, bounded, online, state::direct as direct_state,
    subscription,
};
use ring::hmac;
use serde::Deserialize;
use serde_json::{Value, json};
const GEN_DOMAIN: &[u8] = b"rockstream/ms140/direct-generation/v1\0";
const WRITE_DOMAIN: &[u8] = b"rockstream/ms140/direct-write/v1\0";
const MS146_GEN_DOMAIN: &[u8] = b"rockstream/ms146/direct-generation/v1\0";
const MS146_WRITE_DOMAIN: &[u8] = b"rockstream/ms146/direct-write/v1\0";
const MS147_GEN_DOMAIN: &[u8] = b"rockstream/ms147/direct-generation/v1\0";
const MS147_WRITE_DOMAIN: &[u8] = b"rockstream/ms147/direct-write/v1\0";
const MAX_MUTATIONS: usize = 32;
const MAX_BYTES: usize = 16 * 1024;
const MAX_FRAME: usize = MAX_BYTES + 512;
pub(super) const INPUT_LIMIT: usize = MAX_FRAME + 1;

#[derive(Deserialize)]
#[serde(transparent)]
struct Mutations(
    #[serde(deserialize_with = "super::state::bounded_sequence::<_, _, MAX_MUTATIONS>")]
    Vec<direct_state::Mutation>,
);

pub(super) fn configured(query: Option<rock_sql::ApplicationQuery>) -> Outcome<bool> {
    match std::env::var("ROCKSTREAM_NATIVE_MS140_DIRECT") {
        Err(std::env::VarError::NotPresent) => Ok(false),
        Ok(value) if value == "1" => {
            if !subscription::enabled() || query.is_none() {
                return Err("invalid direct profile".into());
            }
            Ok(true)
        }
        _ => Err("invalid direct profile".into()),
    }
}

pub(super) fn enabled() -> bool {
    std::env::var("ROCKSTREAM_NATIVE_MS140_DIRECT").as_deref() == Ok("1")
}

pub(super) fn store_prefix(bucket: &str, direct: bool, ms140: bool) -> Outcome<String> {
    if !direct {
        if ms140 && bucket.starts_with("direct-") {
            return Err("reserved direct installation".into());
        }
        return Ok(bucket.to_owned());
    }
    if !(3..=56).contains(&bucket.len())
        || bucket.starts_with('-')
        || bucket.ends_with('-')
        || !bucket
            .bytes()
            .all(|v| v.is_ascii_lowercase() || v.is_ascii_digit() || v == b'-')
    {
        return Err("invalid direct installation".into());
    }
    Ok(format!("direct-{bucket}"))
}

pub(super) fn source_identity(installation: &str, ms146: bool) -> String {
    if ms146 {
        format!("direct-ms146:{installation}:1")
    } else {
        format!("direct-ms140:{installation}:1")
    }
}

pub(super) fn source_identity_for_format(
    installation: &str,
    format: super::NativeFormat,
) -> String {
    match format {
        super::NativeFormat::Ms147 => format!("direct-ms147:{installation}:1"),
        _ => source_identity(installation, format.keyed()),
    }
}

pub(super) fn generation_token(
    installation: &str,
    generation: u64,
    ms146: bool,
) -> Outcome<String> {
    let sig = hmac::sign(
        subscription::delivery_key()?,
        &generation_payload(installation, generation, ms146),
    );
    Ok(format!("g1.{generation}.{}", hex(sig.as_ref())))
}

fn generation_payload(installation: &str, generation: u64, ms146: bool) -> Vec<u8> {
    let domain = if ms146 { MS146_GEN_DOMAIN } else { GEN_DOMAIN };
    let mut payload = Vec::with_capacity(domain.len() + installation.len() + 16);
    payload.extend_from_slice(domain);
    append_string(&mut payload, installation);
    payload.extend_from_slice(&generation.to_be_bytes());
    payload
}

fn generation_payload_for_format(
    installation: &str,
    generation: u64,
    format: super::NativeFormat,
) -> Vec<u8> {
    if format == super::NativeFormat::Ms147 {
        let mut payload =
            Vec::with_capacity(MS147_GEN_DOMAIN.len() + installation.len() + 16);
        payload.extend_from_slice(MS147_GEN_DOMAIN);
        append_string(&mut payload, installation);
        payload.extend_from_slice(&generation.to_be_bytes());
        payload
    } else {
        generation_payload(installation, generation, format.keyed())
    }
}

fn check_generation(token: &str, installation: &str, generation: u64, ms146: bool) -> Outcome<()> {
    let mut parts = token.split('.');
    let generation_text = generation.to_string();
    if parts.next() != Some("g1") || parts.next() != Some(generation_text.as_str()) {
        return Err("invalid generation".into());
    }
    let signature = parts.next().ok_or("invalid generation")?;
    if parts.next().is_some() {
        return Err("invalid generation".into());
    }
    let signature = unhex(signature).ok_or("invalid generation")?;
    hmac::verify(
        subscription::delivery_key()?,
        &generation_payload(installation, generation, ms146),
        &signature,
    )
    .map_err(|_| "invalid generation".into())
}

fn append_string(payload: &mut Vec<u8>, value: &str) {
    payload.extend_from_slice(&(value.len() as u16).to_be_bytes());
    payload.extend_from_slice(value.as_bytes());
}

fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        output.push(DIGITS[(byte >> 4) as usize] as char);
        output.push(DIGITS[(byte & 15) as usize] as char);
    }
    output
}

fn unhex(text: &str) -> Option<Vec<u8>> {
    if text.len() != 64
        || !text
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return None;
    }
    let mut output = Vec::with_capacity(32);
    for pair in text.as_bytes().as_chunks::<2>().0 {
        let high = (pair[0] as char).to_digit(16)?;
        let low = (pair[1] as char).to_digit(16)?;
        output.push(((high << 4) | low) as u8);
    }
    Some(output)
}

fn receipt_payload(
    installation: &str,
    generation: u64,
    receipt: &direct_state::Receipt,
    ms146: bool,
) -> Vec<u8> {
    let domain = if ms146 {
        MS146_WRITE_DOMAIN
    } else {
        WRITE_DOMAIN
    };
    let mut payload = Vec::with_capacity(domain.len() + installation.len() + 96);
    payload.extend_from_slice(domain);
    append_string(&mut payload, installation);
    payload.extend_from_slice(&generation.to_be_bytes());
    payload.extend_from_slice(&receipt.sequence.to_be_bytes());
    payload.extend_from_slice(&receipt.parent.0.to_be_bytes());
    payload.extend_from_slice(&receipt.cut.0.to_be_bytes());
    payload.extend_from_slice(&receipt.xid.to_be_bytes());
    payload.extend_from_slice(&receipt.digest);
    payload
}

fn receipt_payload_for_format(
    installation: &str,
    generation: u64,
    receipt: &direct_state::Receipt,
    format: super::NativeFormat,
) -> Vec<u8> {
    if format != super::NativeFormat::Ms147 {
        return receipt_payload(installation, generation, receipt, format.keyed());
    }
    let mut payload = Vec::with_capacity(MS147_WRITE_DOMAIN.len() + installation.len() + 96);
    payload.extend_from_slice(MS147_WRITE_DOMAIN);
    append_string(&mut payload, installation);
    payload.extend_from_slice(&generation.to_be_bytes());
    payload.extend_from_slice(&receipt.sequence.to_be_bytes());
    payload.extend_from_slice(&receipt.parent.0.to_be_bytes());
    payload.extend_from_slice(&receipt.cut.0.to_be_bytes());
    payload.extend_from_slice(&receipt.xid.to_be_bytes());
    payload.extend_from_slice(&receipt.digest);
    payload
}

fn write_token(
    installation: &str,
    generation: u64,
    receipt: &direct_state::Receipt,
    ms146: bool,
) -> Outcome<String> {
    let signature = hmac::sign(
        subscription::delivery_key()?,
        &receipt_payload(installation, generation, receipt, ms146),
    );
    Ok(format!(
        "w1.{}.{}.{}",
        receipt.sequence,
        receipt.cut.0,
        hex(signature.as_ref())
    ))
}

fn error(message: impl AsRef<str>) -> Value {
    json!({"error":message.as_ref()})
}

fn check_input(
    state: &State,
    generation: u64,
    sequence: u64,
    payload: &str,
) -> Outcome<direct_state::Check> {
    let Mutations(mutations) =
        serde_json::from_str::<Mutations>(payload).map_err(|_| "invalid transaction")?;
    if mutations.is_empty() || mutations.len() > MAX_MUTATIONS {
        return Err("invalid transaction".into());
    }
    let digest = direct_state::mutation_digest(&mutations)?;
    state.check_direct(generation, sequence, digest, payload.len(), &mutations)
}

fn fields(command: &str) -> impl Iterator<Item = &str> {
    command.splitn(5, ' ')
}

pub(super) async fn request(
    authority: &Authority,
    state: &mut State,
    engine: &mut Engine<'_>,
    turns: &mut subscription::Turns,
    command: &str,
) -> Outcome<Value> {
    if command.len() > MAX_FRAME {
        return Ok(error("direct frame capacity"));
    }
    let mut parts = fields(command);
    if parts.next() != Some("direct") {
        return Ok(error("invalid direct command"));
    }
    let action = parts.next();
    let token = match parts.next() {
        Some(token) if !token.is_empty() => token,
        _ => return Ok(error("invalid direct command")),
    };
    let installation = state
        .direct_installation()
        .ok_or("missing direct installation")?
        .to_owned();
    let generation = state.direct_generation()?;
    let ms146 = state.ms146();
    if let Err(reason) = check_generation(token, &installation, generation, ms146) {
        return Ok(error(reason.to_string()));
    }
    match action {
        Some("status") if parts.next().is_none() => {
            let last = state.direct_receipt();
            Ok(json!({
                "status":"active",
                "generation":generation,
                "generation_token":generation_token(&installation, generation, ms146)?,
                "floor":state.direct_floor()?,
                "cut":state.cut.0,
                "last_token":last.map(|receipt| write_token(&installation, generation, receipt, ms146)).transpose()?,
            }))
        }
        Some("write") => {
            let sequence = match parts.next().and_then(|v| v.parse::<u64>().ok()) {
                Some(sequence) => sequence,
                None => return Ok(error("invalid request sequence")),
            };
            let payload = match parts.next() {
                Some(payload) if payload.len() <= MAX_BYTES => payload,
                Some(_) => return Ok(error("direct transaction capacity")),
                None => return Ok(error("invalid direct command")),
            };
            engine.counters.begin_work();
            if let Err(reason) = engine.counters.charge_work(subscription::TURN_WORK) {
                engine.counters.finish_activation();
                return Err(reason.into());
            }
            let checked = check_input(state, generation, sequence, payload);
            engine.counters.finish_activation();
            let check = match checked {
                Ok(check) => check,
                Err(reason) => return Ok(error(reason.to_string())),
            };
            match check {
                direct_state::Check::Reject(reason) => Ok(error(reason)),
                direct_state::Check::Replay(receipt) => Ok(json!({
                    "status":"accepted",
                    "cut":receipt.cut.0,
                    "token":write_token(&installation, generation, &receipt, ms146)?,
                    "replayed":true,
                })),
                direct_state::Check::Apply(prepared) => {
                    if !turns.before_input(authority, state).await? {
                        return Ok(error("acknowledgement grace"));
                    }
                    if state.pending()
                        && !bounded("extend build", authority.admit_pending()).await?
                    {
                        state.abort_view(super::state::lifecycle::Reason::Capacity)?;
                        let (batch, rows, head_bytes, put_bytes) =
                            state.control_batch_measured()?;
                        bounded(
                            "cancel under pressure",
                            authority.commit(batch, BatchKind::Cancel, rows),
                        )
                        .await?;
                        authority.record_control_bytes(head_bytes, put_bytes)?;
                    }
                    if !state.pending() {
                        bounded("direct admission", subscription::barrier(authority)).await?;
                    }
                    let applied = state.apply_direct(engine, prepared)?;
                    let direct_state::Applied::Commit(batch, receipt) = applied;
                    let rows = state.batch_rows();
                    bounded(
                        "direct commit",
                        authority.commit(batch, BatchKind::Data, rows),
                    )
                    .await?;
                    if !state.pending() {
                        bounded("direct checkpoint", online::checkpoint(&authority.db)).await?;
                    }
                    authority.check()?;
                    Ok(json!({
                        "status":"accepted",
                        "cut":receipt.cut.0,
                        "token":write_token(&installation, generation, &receipt, ms146)?,
                    }))
                }
            }
        }
        _ => Ok(error("invalid direct command")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn direct_write_frames_keep_sequence_separate_from_json() {
        let mut parts = fields("direct write g1.test 2 [1, 2]").skip(3);
        assert_eq!(parts.next().and_then(|s| s.parse::<u64>().ok()), Some(2));
        assert_eq!(parts.next(), Some("[1, 2]"));
        for invalid in ["direct write g1.test", "direct write g1.test x []"] {
            assert!(
                fields(invalid)
                    .nth(3)
                    .and_then(|s| s.parse::<u64>().ok())
                    .is_none()
            );
        }
    }

    #[test]
    fn tokens_bind_installation_and_generation() -> Outcome<()> {
        subscription::test_key();
        let token = generation_token("direct-test", 4, false)?;
        check_generation(&token, "direct-test", 4, false)?;
        assert!(check_generation(&token, "other", 4, false).is_err());
        assert!(check_generation(&token, "direct-test", 5, false).is_err());
        assert!(check_generation("g1.4.00", "direct-test", 4, false).is_err());
        // Cross-format isolation: MS-140 and MS-146 tokens cannot cross-verify.
        assert!(check_generation(&token, "direct-test", 4, true).is_err());
        let ms146_token = generation_token("direct-test", 4, true)?;
        check_generation(&ms146_token, "direct-test", 4, true)?;
        assert!(check_generation(&ms146_token, "direct-test", 4, false).is_err());
        let receipt = direct_state::Receipt {
            sequence: 1,
            digest: [7u8; 32],
            parent: super::super::SourceEnd(1),
            cut: super::super::SourceEnd(2),
            xid: 1,
        };
        assert_ne!(
            write_token("direct-test", 1, &receipt, false)?,
            write_token("direct-test", 1, &receipt, true)?
        );
        Ok(())
    }

    #[test]
    fn store_namespace_is_separate_and_bounded() -> Outcome<()> {
        assert_eq!(store_prefix("tenant-a", true, true)?, "direct-tenant-a");
        assert_eq!(store_prefix("tenant-a", false, true)?, "tenant-a");
        assert!(store_prefix("", true, true).is_err());
        assert!(store_prefix(&"a".repeat(57), true, true).is_err());
        assert!(store_prefix("direct-tenant-a", false, true).is_err());
        assert_eq!(
            store_prefix("direct-tenant-a", false, false)?,
            "direct-tenant-a"
        );
        Ok(())
    }
}
