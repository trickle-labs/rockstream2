use slatedb::object_store::client::HttpRequest;
use slatedb::object_store::signer::Url;
use std::collections::BTreeMap;

pub(crate) const MAX_BATCH_RESPONSE_BYTES: usize = 65_536;

pub(crate) fn is_delete_candidate(request: &HttpRequest) -> bool {
    request.method().as_str() == "POST"
        && request.uri().query().is_some_and(|query| {
            query
                .split('&')
                .any(|pair| pair.split_once('=') == Some(("comp", "batch")))
        })
}

pub(crate) fn delete_targets<'a>(request: &'a HttpRequest) -> Option<Vec<(&'a str, &'a str)>> {
    const MAX_BATCH_BYTES: usize = 131_072;
    let outer = Url::parse(&request.uri().to_string()).ok()?;
    if request.method().as_str() != "POST"
        || outer
            .query_pairs()
            .filter(|(key, value)| {
                (key == "comp" && value == "batch") || (key == "restype" && value == "container")
            })
            .count()
            != 2
    {
        return None;
    }
    let content_type = request.headers().get("content-type")?.to_str().ok()?;
    let boundary = content_type.strip_prefix("multipart/mixed; boundary=batch_")?;
    if boundary.len() != 22
        || !boundary
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'/'))
        || request.headers().get_all("content-type").iter().count() != 1
        || request.headers().get_all("content-length").iter().count() != 1
    {
        return None;
    }
    let body = request.body().as_bytes()?;
    if body.is_empty()
        || body.len() > MAX_BATCH_BYTES
        || request
            .headers()
            .get("content-length")
            .and_then(|value| value.to_str().ok())
            != Some(body.len().to_string().as_str())
    {
        return None;
    }

    fn line<'a>(body: &'a [u8], cursor: &mut usize) -> Option<&'a [u8]> {
        let rest = body.get(*cursor..)?;
        let end = rest.windows(2).position(|window| window == b"\r\n")?;
        let line = &rest[..end];
        *cursor += end + 2;
        Some(line)
    }
    fn header(line: &[u8]) -> Option<(&str, &str)> {
        let line = std::str::from_utf8(line).ok()?;
        let (name, value) = line.split_once(": ")?;
        (valid_header_name(name.as_bytes()) && valid_header_value(value.as_bytes()))
            .then_some((name, value))
    }

    let marker = format!("--batch_{boundary}");
    let closing = format!("{marker}--");
    let mut cursor = 0;
    let mut targets = Vec::new();
    loop {
        let part = line(body, &mut cursor)?;
        if part == closing.as_bytes() {
            return (cursor == body.len() && !targets.is_empty()).then_some(targets);
        }
        if part != marker.as_bytes() || targets.len() >= 256 {
            return None;
        }
        let mut part_headers = BTreeMap::new();
        loop {
            let value = line(body, &mut cursor)?;
            if value.is_empty() {
                break;
            }
            let (name, value) = header(value)?;
            if part_headers
                .insert(name.to_ascii_lowercase(), value.to_owned())
                .is_some()
            {
                return None;
            }
        }
        if part_headers.get("content-type").map(String::as_str) != Some("application/http")
            || part_headers
                .get("content-transfer-encoding")
                .map(String::as_str)
                != Some("binary")
            || part_headers.get("content-id").map(String::as_str)
                != Some(targets.len().to_string().as_str())
        {
            return None;
        }
        let request_line = std::str::from_utf8(line(body, &mut cursor)?).ok()?;
        let mut words = request_line.split(' ');
        let (Some("DELETE"), Some(target), Some("HTTP/1.1"), None) =
            (words.next(), words.next(), words.next(), words.next())
        else {
            return None;
        };
        let (path, query) = target.split_once('?')?;
        if path.len() <= 1
            || query.is_empty()
            || !path
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'/' | b'-' | b'_' | b'.'))
            || path
                .split('/')
                .any(|segment| segment == "." || segment == "..")
        {
            return None;
        }
        let nested = Url::parse(&format!("https://batch.invalid{target}")).ok()?;
        if nested.path() != path || nested.query() != Some(query) || nested.fragment().is_some() {
            return None;
        }
        let mut subrequest_headers = BTreeMap::new();
        let mut authorization_seen = false;
        loop {
            let value = line(body, &mut cursor)?;
            if value.is_empty() {
                break;
            }
            let (name, value) = header(value)?;
            match name.to_ascii_lowercase().as_str() {
                "authorization"
                    if !authorization_seen
                        && !value.is_empty()
                        && value
                            .bytes()
                            .all(|byte| byte == b' ' || byte.is_ascii_graphic()) =>
                {
                    // The header may contain a bearer credential; validate shape without retaining it.
                    authorization_seen = true;
                }
                "content-length" | "date" | "x-ms-version" => {
                    let name = name.to_ascii_lowercase();
                    if subrequest_headers.insert(name, value.to_owned()).is_some() {
                        return None;
                    }
                }
                _ => return None,
            }
        }
        if subrequest_headers.get("content-length").map(String::as_str) != Some("0")
            || line(body, &mut cursor) != Some(&b""[..])
        {
            return None;
        }
        targets.push((path, query));
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct DeleteResponseSummary {
    pub parts: usize,
    pub successful_parts: usize,
}

fn line<'a>(body: &'a [u8], cursor: &mut usize) -> Option<&'a [u8]> {
    let rest = body.get(*cursor..)?;
    let end = rest.windows(2).position(|window| window == b"\r\n")?;
    let line = &rest[..end];
    *cursor += end + 2;
    Some(line)
}

fn valid_header_name(name: &[u8]) -> bool {
    !name.is_empty()
        && name.iter().all(|byte| {
            byte.is_ascii_alphanumeric()
                || matches!(
                    *byte,
                    b'!' | b'#'
                        | b'$'
                        | b'%'
                        | b'&'
                        | b'\''
                        | b'*'
                        | b'+'
                        | b'-'
                        | b'.'
                        | b'^'
                        | b'_'
                        | b'`'
                        | b'|'
                        | b'~'
                )
        })
}

fn valid_header_value(value: &[u8]) -> bool {
    value
        .iter()
        .all(|byte| *byte == b'\t' || (0x20..=0x7e).contains(byte))
}

fn split_header(line: &[u8]) -> Option<(&[u8], &[u8])> {
    let colon = line.iter().position(|byte| *byte == b':')?;
    Some((&line[..colon], &line[colon + 1..]))
}

fn response_boundary(content_type: &str) -> Option<&str> {
    let boundary = content_type.strip_prefix("multipart/mixed; boundary=")?;
    (1..=70)
        .contains(&boundary.len())
        .then_some(boundary)
        .filter(|boundary| {
            boundary
                .bytes()
                .all(|byte| byte.is_ascii_graphic() && byte != b'"')
        })
}

pub(crate) fn validate_delete_response(
    outer_status: u16,
    content_type: Option<&str>,
    body: &[u8],
    expected_parts: usize,
) -> Option<DeleteResponseSummary> {
    if outer_status != 202
        || body.len() > MAX_BATCH_RESPONSE_BYTES
        || !(1..=256).contains(&expected_parts)
    {
        return None;
    }
    let boundary = response_boundary(content_type?)?.as_bytes();
    let marker = [b"--".as_slice(), boundary].concat();
    let closing = [marker.as_slice(), b"--"].concat();
    let mut seen = vec![false; expected_parts];
    let mut summary = DeleteResponseSummary::default();
    let mut cursor = 0;

    loop {
        let part_marker = if body.get(cursor..)? == closing {
            cursor = body.len();
            closing.as_slice()
        } else {
            line(body, &mut cursor)?
        };
        if part_marker == closing {
            return (cursor == body.len() && summary.parts == expected_parts).then_some(summary);
        }
        if part_marker != marker || summary.parts >= expected_parts {
            return None;
        }

        let mut content_id = None;
        let mut content_type_seen = false;
        let mut transfer_encoding_seen = false;
        let mut header_count = 0;
        loop {
            let header = line(body, &mut cursor)?;
            if header.is_empty() {
                break;
            }
            header_count += 1;
            if header_count > 10 {
                return None;
            }
            let (name, value) = split_header(header)?;
            if !valid_header_name(name) || !valid_header_value(value) {
                return None;
            }
            let value = value.strip_prefix(b" ").unwrap_or(value);
            if name.eq_ignore_ascii_case(b"content-id") {
                if content_id.is_some() || value.is_empty() || !value.iter().all(u8::is_ascii_digit)
                {
                    return None;
                }
                content_id = std::str::from_utf8(value).ok()?.parse::<usize>().ok();
            } else if name.eq_ignore_ascii_case(b"content-type") {
                if content_type_seen || value != b"application/http" {
                    return None;
                }
                content_type_seen = true;
            } else if name.eq_ignore_ascii_case(b"content-transfer-encoding") {
                if transfer_encoding_seen || value != b"binary" {
                    return None;
                }
                transfer_encoding_seen = true;
            }
        }
        if !content_type_seen {
            return None;
        }
        let id = content_id.filter(|id| *id < expected_parts)?;
        if std::mem::replace(&mut seen[id], true) {
            return None;
        }
        let end = body
            .get(cursor..)?
            .windows(marker.len())
            .position(|window| window == marker)?
            + cursor;
        if end < 2 || body.get(end - 2..end)? != b"\r\n" {
            return None;
        }
        let mut status_cursor = 0;
        let part = body.get(cursor..end)?;
        let status_line = line(part, &mut status_cursor)?;
        let status = status_line.strip_prefix(b"HTTP/1.1 ")?;
        let code = status.get(..3)?;
        if !code.iter().all(u8::is_ascii_digit) || (status.len() > 3 && status[3] != b' ') {
            return None;
        }
        let code = std::str::from_utf8(code).ok()?.parse::<u16>().ok()?;
        if !(100..=599).contains(&code) {
            return None;
        }
        let mut inner_headers = 0;
        loop {
            let header = line(part, &mut status_cursor)?;
            if header.is_empty() {
                break;
            }
            inner_headers += 1;
            if inner_headers > 48 {
                return None;
            }
            let (name, value) = split_header(header)?;
            if !valid_header_name(name) || !valid_header_value(value) {
                return None;
            }
        }
        summary.parts += 1;
        if (200..300).contains(&code) {
            summary.successful_parts += 1;
        }
        cursor = end;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn response(parts: &[(&str, u16)]) -> Vec<u8> {
        let mut body = Vec::new();
        for (id, status) in parts {
            body.extend_from_slice(
                b"--batchresponse_test\r\nContent-Type: application/http\r\nContent-ID: ",
            );
            body.extend_from_slice(id.as_bytes());
            body.extend_from_slice(b"\r\n\r\nHTTP/1.1 ");
            body.extend_from_slice(format!("{status} Result").as_bytes());
            body.extend_from_slice(b"\r\n\r\n");
        }
        body.extend_from_slice(b"--batchresponse_test--\r\n");
        body
    }

    #[test]
    fn response_ids_may_be_reordered_and_preserve_per_part_failures() {
        let body = response(&[("1", 404), ("0", 202)]);
        assert_eq!(
            validate_delete_response(
                202,
                Some("multipart/mixed; boundary=batchresponse_test"),
                &body,
                2,
            ),
            Some(DeleteResponseSummary {
                parts: 2,
                successful_parts: 1,
            })
        );
    }

    #[test]
    fn response_rejects_missing_duplicate_extra_and_out_of_range_ids() {
        for parts in [
            vec![("0", 202)],
            vec![("0", 202), ("0", 404)],
            vec![("0", 202), ("1", 204), ("2", 404)],
            vec![("0", 202), ("2", 404)],
        ] {
            assert!(validate_delete_response(
                202,
                Some("multipart/mixed; boundary=batchresponse_test"),
                &response(&parts),
                2,
            )
            .is_none());
        }
    }

    #[test]
    fn response_rejects_malformed_truncated_oversized_and_wrong_outer_status() {
        let good = response(&[("0", 202)]);
        let content_type = Some("multipart/mixed; boundary=batchresponse_test");
        assert!(validate_delete_response(200, content_type, &good, 1).is_none());
        assert!(validate_delete_response(202, None, &good, 1).is_none());
        assert!(validate_delete_response(202, content_type, &good[..good.len() - 4], 1).is_none());
        assert!(validate_delete_response(
            202,
            content_type,
            &vec![b'x'; MAX_BATCH_RESPONSE_BYTES + 1],
            1,
        )
        .is_none());
        assert!(
            validate_delete_response(202, content_type, &response(&[("bad", 202)]), 1,).is_none()
        );
        let duplicate_id = std::str::from_utf8(&good)
            .unwrap()
            .replace("Content-ID: 0\r\n", "Content-ID: 0\r\nContent-ID: 0\r\n")
            .into_bytes();
        assert!(validate_delete_response(202, content_type, &duplicate_id, 1).is_none());
        let malformed_status = std::str::from_utf8(&good)
            .unwrap()
            .replace("HTTP/1.1 202 Result", "HTTP/1.1\t202 Result")
            .into_bytes();
        assert!(validate_delete_response(202, content_type, &malformed_status, 1).is_none());
    }
}
