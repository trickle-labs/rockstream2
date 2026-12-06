use slatedb::object_store::client::HttpRequest;
use slatedb::object_store::signer::Url;
use std::collections::BTreeMap;

pub(crate) fn delete_targets(request: &HttpRequest) -> Option<Vec<(String, String)>> {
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
        (!name.is_empty() && name.is_ascii() && value.is_ascii()).then_some((name, value))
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
        loop {
            let value = line(body, &mut cursor)?;
            if value.is_empty() {
                break;
            }
            let (name, value) = header(value)?;
            let name = name.to_ascii_lowercase();
            if !matches!(name.as_str(), "content-length" | "date" | "x-ms-version")
                || subrequest_headers.insert(name, value.to_owned()).is_some()
            {
                return None;
            }
        }
        if subrequest_headers.get("content-length").map(String::as_str) != Some("0")
            || line(body, &mut cursor) != Some(&b""[..])
        {
            return None;
        }
        targets.push((path.to_owned(), query.to_owned()));
    }
}
