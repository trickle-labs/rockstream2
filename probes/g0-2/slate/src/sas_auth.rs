//! Explicit user-delegation SAS transport; query is attached below instrumentation.
use async_trait::async_trait;
use slatedb::object_store::{
    client::{
        ClientOptions, HttpClient, HttpConnector, HttpError, HttpErrorKind, HttpRequest,
        HttpResponse, HttpService,
    },
    signer::Url,
    Result,
};
use std::{
    collections::BTreeMap,
    fmt,
    io::{self, Read},
    os::unix::fs::{MetadataExt, PermissionsExt},
    path::Path,
    sync::Arc,
};
use time::{format_description::well_known::Rfc3339, Duration, OffsetDateTime};

fn denied() -> HttpError {
    HttpError::new(
        HttpErrorKind::Unknown,
        io::Error::other("SAS transport rejected request"),
    )
}
fn invalid() -> io::Error {
    io::Error::other("invalid or unavailable delegation SAS")
}

fn parse_sas_time(value: &str) -> io::Result<OffsetDateTime> {
    if let Ok(parsed) = OffsetDateTime::parse(value, &Rfc3339) {
        return Ok(parsed);
    }
    // Azure CLI emits SAS start/expiry at minute precision; delegation-key times retain seconds.
    if value.is_ascii()
        && value.len() == 17
        && value.as_bytes()[10] == b'T'
        && value.as_bytes()[13] == b':'
        && value.ends_with('Z')
    {
        return OffsetDateTime::parse(&format!("{}:00Z", &value[..16]), &Rfc3339)
            .map_err(|_| invalid());
    }
    Err(invalid())
}

pub struct SasToken {
    raw: String,
    expires: OffsetDateTime,
    signature: String,
    encoded_signature: String,
    query_pairs: Vec<(String, String)>,
}
impl fmt::Debug for SasToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SasToken([redacted])")
    }
}
impl SasToken {
    pub fn from_file(path: &Path, now: OffsetDateTime) -> io::Result<Self> {
        use rustix::fs::{openat, Mode, OFlags};
        let parent = path.parent().ok_or_else(invalid)?;
        let name = path.file_name().ok_or_else(invalid)?;
        let directory =
            crate::mutation_journal::trusted_directory(parent).map_err(|_| invalid())?;
        let fd = openat(
            &directory,
            name,
            OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
            Mode::empty(),
        )
        .map_err(|_| invalid())?;
        let file = std::fs::File::from(fd);
        let info = file.metadata().map_err(|_| invalid())?;
        if !info.is_file()
            || info.nlink() != 1
            || info.uid() != rustix::process::geteuid().as_raw()
            || info.permissions().mode() & 0o077 != 0
            || info.len() > 4096
        {
            return Err(invalid());
        }
        let mut token = String::new();
        file.take(4097)
            .read_to_string(&mut token)
            .map_err(|_| invalid())?;
        if token.len() > 4096 {
            return Err(invalid());
        }
        if token.ends_with('\n') {
            token.pop();
        }
        Self::parse(&token, now)
    }
    pub(crate) fn matches_handoff(&self, sha256: &str, deadline: OffsetDateTime) -> bool {
        use sha2::{Digest, Sha256};
        deadline <= self.expires && format!("{:x}", Sha256::digest(self.raw.as_bytes())) == sha256
    }

    pub(crate) fn query_pairs(&self) -> Vec<(String, String)> {
        self.query_pairs.clone()
    }

    pub(crate) fn parse(raw: &str, now: OffsetDateTime) -> io::Result<Self> {
        if raw.is_empty()
            || raw.len() > 4096
            || !raw.is_ascii()
            || raw
                .bytes()
                .any(|b| b.is_ascii_control() || b == b' ' || b == b'#' || b == b'?')
        {
            return Err(invalid());
        }
        let encoded = raw.as_bytes();
        let mut i = 0;
        while i < encoded.len() {
            if encoded[i] == b'%' {
                if i + 2 >= encoded.len()
                    || !encoded[i + 1].is_ascii_hexdigit()
                    || !encoded[i + 2].is_ascii_hexdigit()
                {
                    return Err(invalid());
                }
                i += 3;
            } else {
                i += 1;
            }
        }
        let url = Url::parse(&format!("https://example.invalid/?{raw}")).map_err(|_| invalid())?;
        let mut fields = BTreeMap::new();
        let mut query_pairs = Vec::new();
        for (key, value) in url.query_pairs() {
            let key = key.into_owned();
            let value = value.into_owned();
            if !matches!(
                key.as_str(),
                "sp" | "st"
                    | "se"
                    | "spr"
                    | "sv"
                    | "sr"
                    | "sig"
                    | "skoid"
                    | "sktid"
                    | "skt"
                    | "ske"
                    | "sks"
                    | "skv"
            ) || value.is_empty()
                || fields.insert(key.clone(), value.clone()).is_some()
            {
                return Err(invalid());
            }
            query_pairs.push((key, value));
        }
        let get = |key: &str| fields.get(key).map(String::as_str).ok_or_else(invalid);
        if get("sp")? != "rcwdl"
            || get("sr")? != "c"
            || get("spr")? != "https"
            || get("sks")? != "b"
        {
            return Err(invalid());
        }
        for name in ["skoid", "sktid"] {
            uuid::Uuid::parse_str(get(name)?).map_err(|_| invalid())?;
        }
        for name in ["sv", "skv"] {
            let v = get(name)?.as_bytes();
            if v.len() != 10
                || v[4] != b'-'
                || v[7] != b'-'
                || v.iter()
                    .enumerate()
                    .any(|(i, c)| i != 4 && i != 7 && !c.is_ascii_digit())
            {
                return Err(invalid());
            }
        }
        let parse = |key| parse_sas_time(get(key)?);
        let (start, end, delegation_start, delegation_end) =
            (parse("st")?, parse("se")?, parse("skt")?, parse("ske")?);
        if start > now
            || end <= now
            || end > now + Duration::hours(24)
            || delegation_start > start
            || delegation_end < end
            || delegation_end - delegation_start > Duration::days(7)
        {
            return Err(invalid());
        }
        let signature = get("sig")?;
        if signature.len() != 44
            || !signature.ends_with('=')
            || !signature.as_bytes()[..43]
                .iter()
                .all(|b| b.is_ascii_alphanumeric() || matches!(*b, b'+' | b'/'))
        {
            return Err(invalid());
        }
        let encoded_signature = raw
            .split('&')
            .find_map(|pair| pair.strip_prefix("sig="))
            .ok_or_else(invalid)?;
        Ok(Self {
            raw: raw.to_owned(),
            expires: end,
            signature: signature.to_owned(),
            encoded_signature: encoded_signature.to_owned(),
            query_pairs,
        })
    }
}

pub struct SasConnector {
    pub inner: Arc<dyn HttpConnector>,
    pub token: Arc<SasToken>,
    pub account: String,
    pub container: String,
    pub run_prefix: String,
}
impl fmt::Debug for SasConnector {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SasConnector([redacted])")
    }
}
impl HttpConnector for SasConnector {
    fn connect(&self, opts: &ClientOptions) -> Result<HttpClient> {
        Ok(HttpClient::new(SasService {
            inner: self.inner.connect(opts)?,
            token: self.token.clone(),
            account: self.account.clone(),
            container: self.container.clone(),
            run_prefix: self.run_prefix.clone(),
        }))
    }
}
struct SasService {
    inner: HttpClient,
    token: Arc<SasToken>,
    account: String,
    container: String,
    run_prefix: String,
}

const SAS_KEYS: &[&str] = &[
    "sig", "sp", "st", "se", "spr", "sv", "sr", "skoid", "sktid", "skt", "ske", "sks", "skv",
    "saoid", "suoid", "scid", "ses", "sip", "si",
];

fn parsed_query(parsed: &Url, token: &SasToken) -> Option<BTreeMap<String, String>> {
    let expected: BTreeMap<_, _> = token.query_pairs.iter().cloned().collect();
    let mut auth = BTreeMap::new();
    let mut operation = BTreeMap::new();
    for (key, value) in parsed.query_pairs() {
        let key = key.into_owned();
        let value = value.into_owned();
        if SAS_KEYS.contains(&key.as_str()) {
            if !expected.contains_key(&key) || auth.insert(key, value).is_some() {
                return None;
            }
        } else if operation.insert(key, value).is_some() {
            return None;
        }
    }
    (auth == expected).then_some(operation)
}

fn request_query(uri: &impl fmt::Display, token: &SasToken) -> Option<BTreeMap<String, String>> {
    parsed_query(&Url::parse(&uri.to_string()).ok()?, token)
}

fn attach_sas_if_missing(url: &mut Url, token: &SasToken) -> bool {
    if parsed_query(url, token).is_some() {
        return true;
    }
    if url
        .query_pairs()
        .any(|(key, _)| SAS_KEYS.contains(&key.as_ref()))
    {
        return false;
    }
    let mut operation = BTreeMap::new();
    if url.query_pairs().any(|(key, value)| {
        operation
            .insert(key.into_owned(), value.into_owned())
            .is_some()
    }) {
        return false;
    }
    url.query_pairs_mut().extend_pairs(token.query_pairs.iter());
    parsed_query(url, token).is_some()
}

fn run_prefix_filter(value: &str, run_prefix: &str) -> bool {
    (value == run_prefix
        || value
            .strip_prefix(run_prefix)
            .is_some_and(|suffix| suffix.starts_with('/')))
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'/' | b'-' | b'_' | b'.'))
        && !value
            .split('/')
            .any(|segment| segment == "." || segment == "..")
}

fn blob_batch_is_run_scoped(
    request: &HttpRequest,
    account: &str,
    container: &str,
    run_prefix: &str,
    token: &SasToken,
) -> bool {
    const MAX_BATCH_BYTES: usize = 131_072;
    let Some(operation) = request_query(request.uri(), token) else {
        return false;
    };
    if operation.len() != 2
        || operation.get("restype").map(String::as_str) != Some("container")
        || operation.get("comp").map(String::as_str) != Some("batch")
    {
        return false;
    }
    let Some(content_type) = request.headers().get("content-type") else {
        return false;
    };
    let Ok(content_type) = content_type.to_str() else {
        return false;
    };
    let Some(boundary) = content_type.strip_prefix("multipart/mixed; boundary=batch_") else {
        return false;
    };
    if boundary.len() != 22
        || !boundary
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'/'))
        || request.headers().get_all("content-type").iter().count() != 1
        || request.headers().get_all("content-length").iter().count() != 1
    {
        return false;
    }
    let Some(body) = request.body().as_bytes() else {
        return false;
    };
    if body.is_empty()
        || body.len() > MAX_BATCH_BYTES
        || request
            .headers()
            .get("content-length")
            .and_then(|value| value.to_str().ok())
            != Some(body.len().to_string().as_str())
    {
        return false;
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
    let mut parts = 0usize;
    loop {
        let Some(part) = line(body, &mut cursor) else {
            return false;
        };
        if part == closing.as_bytes() {
            return cursor == body.len() && parts > 0;
        }
        if part != marker.as_bytes() || parts >= 256 {
            return false;
        }
        let mut part_headers = BTreeMap::new();
        loop {
            let Some(value) = line(body, &mut cursor) else {
                return false;
            };
            if value.is_empty() {
                break;
            }
            let Some((name, value)) = header(value) else {
                return false;
            };
            if part_headers
                .insert(name.to_ascii_lowercase(), value.to_owned())
                .is_some()
            {
                return false;
            }
        }
        if part_headers.get("content-type").map(String::as_str) != Some("application/http")
            || part_headers
                .get("content-transfer-encoding")
                .map(String::as_str)
                != Some("binary")
            || part_headers.get("content-id").map(String::as_str)
                != Some(parts.to_string().as_str())
        {
            return false;
        }
        let Some(request_line) = line(body, &mut cursor) else {
            return false;
        };
        let Ok(request_line) = std::str::from_utf8(request_line) else {
            return false;
        };
        let mut words = request_line.split(' ');
        let (Some("DELETE"), Some(target), Some("HTTP/1.1"), None) =
            (words.next(), words.next(), words.next(), words.next())
        else {
            return false;
        };
        let Some((path, query)) = target.split_once('?') else {
            return false;
        };
        let expected_path = format!("/{container}/{run_prefix}/");
        if !path.starts_with(&expected_path)
            || path.len() <= expected_path.len()
            || !path
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'/' | b'-' | b'_' | b'.'))
            || path
                .split('/')
                .any(|segment| segment == "." || segment == "..")
        {
            return false;
        }
        let Ok(nested) = Url::parse(&format!("https://{account}.blob.core.windows.net{target}"))
        else {
            return false;
        };
        if parsed_query(&nested, token).is_none_or(|operation| !operation.is_empty())
            || nested.query() != Some(query)
        {
            return false;
        }
        let mut subrequest_headers = BTreeMap::new();
        loop {
            let Some(value) = line(body, &mut cursor) else {
                return false;
            };
            if value.is_empty() {
                break;
            }
            let Some((name, value)) = header(value) else {
                return false;
            };
            let name = name.to_ascii_lowercase();
            if matches!(
                name.as_str(),
                "authorization"
                    | "x-ms-copy-source"
                    | "x-ms-copy-source-authorization"
                    | "x-ms-source-if-match"
            ) || subrequest_headers.insert(name, value.to_owned()).is_some()
            {
                return false;
            }
        }
        if subrequest_headers.get("content-length").map(String::as_str) != Some("0") {
            return false;
        }
        if line(body, &mut cursor) != Some(&b""[..]) {
            return false;
        }
        parts += 1;
    }
}
impl fmt::Debug for SasService {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SasService([redacted])")
    }
}
#[async_trait]
impl HttpService for SasService {
    async fn call(&self, mut request: HttpRequest) -> std::result::Result<HttpResponse, HttpError> {
        const COPY_MARKER: &str = "x-g02-internal-sync-copy";
        let source = request.headers().get("x-ms-copy-source");
        let marked = request.headers().get_all(COPY_MARKER).iter().count() == 1
            && request
                .headers()
                .get(COPY_MARKER)
                .is_some_and(|h| h == "put-from-url");
        if source.is_some() != marked || request.headers().contains_key(COPY_MARKER) != marked {
            return Err(denied());
        }
        if marked {
            let source = source.and_then(|v| v.to_str().ok()).ok_or_else(denied)?;
            let mut parsed = Url::parse(source).map_err(|_| denied())?;
            if !attach_sas_if_missing(&mut parsed, &self.token) {
                return Err(denied());
            }
            let expected_host = format!("{}.blob.core.windows.net", self.account);
            let expected_prefix = format!("/{}/{}/", self.container, self.run_prefix);
            let safe_path = parsed.path().starts_with(&expected_prefix)
                && parsed.path().len() > expected_prefix.len()
                && parsed
                    .path()
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'/' | b'-' | b'_' | b'.'))
                && !parsed.path().split('/').any(|p| p == "." || p == "..");
            let source_etag = request
                .headers()
                .get("x-ms-source-if-match")
                .and_then(|v| v.to_str().ok());
            let safe_etag = source_etag.is_some_and(|v| {
                let b = v.as_bytes();
                (3..=512).contains(&b.len())
                    && b.first() == Some(&b'"')
                    && b.last() == Some(&b'"')
                    && b[1..b.len() - 1]
                        .iter()
                        .all(|x| *x == 0x21 || (0x23..=0x7e).contains(x))
            });
            if request.method().as_str() != "PUT"
                || request.body().content_length() != 0
                || request.headers().get_all("content-length").iter().count() != 1
                || request
                    .headers()
                    .get("content-length")
                    .is_none_or(|h| h != "0")
                || request.headers().get_all("x-ms-blob-type").iter().count() != 1
                || !safe_etag
                || request
                    .headers()
                    .contains_key("x-ms-copy-source-authorization")
                || request.headers().contains_key("if-match")
                || request.headers().get_all("if-none-match").iter().count() > 1
                || request
                    .headers()
                    .get("if-none-match")
                    .is_some_and(|h| h != "*")
                || request.headers().get_all("x-ms-copy-source").iter().count() != 1
                || request
                    .headers()
                    .get_all("x-ms-source-if-match")
                    .iter()
                    .count()
                    != 1
                || request
                    .headers()
                    .get("x-ms-blob-type")
                    .is_none_or(|h| h != "BlockBlob")
                || request.headers().contains_key("x-ms-requires-sync")
                || parsed.scheme() != "https"
                || parsed.host_str() != Some(expected_host.as_str())
                || parsed.port().is_some()
                || !parsed.username().is_empty()
                || parsed.password().is_some()
                || parsed_query(&parsed, &self.token).is_none_or(|operation| !operation.is_empty())
                || parsed.fragment().is_some()
                || !safe_path
                || parsed.as_str().len() > 2048
            {
                return Err(denied());
            }
            let mut value = parsed
                .as_str()
                .parse::<reqwest::header::HeaderValue>()
                .map_err(|_| denied())?;
            value.set_sensitive(true);
            request.headers_mut().insert("x-ms-copy-source", value);
            request.headers_mut().remove(COPY_MARKER);
        }
        let mut destination = Url::parse(&request.uri().to_string()).map_err(|_| denied())?;
        if !attach_sas_if_missing(&mut destination, &self.token) {
            return Err(denied());
        }
        *request.uri_mut() = destination.as_str().parse().map_err(|_| denied())?;
        let uri = request.uri().clone();
        let host = format!("{}.blob.core.windows.net", self.account);
        let prefix = format!("/{}/{}/", self.container, self.run_prefix);
        let path = uri.path();
        let container_path = format!("/{}", self.container);
        let operation = request_query(&uri, &self.token).ok_or_else(denied)?;
        let list_scope = path == container_path
            && request.method().as_str() == "GET"
            && operation.get("restype").map(String::as_str) == Some("container")
            && operation.get("comp").map(String::as_str) == Some("list")
            && operation
                .get("prefix")
                .is_some_and(|value| run_prefix_filter(value, &self.run_prefix))
            && operation.keys().all(|key| {
                matches!(
                    key.as_str(),
                    "restype"
                        | "comp"
                        | "prefix"
                        | "marker"
                        | "startFrom"
                        | "maxresults"
                        | "delimiter"
                        | "include"
                        | "timeout"
                )
            })
            && operation
                .get("startFrom")
                .is_none_or(|value| run_prefix_filter(value, &self.run_prefix));
        if list_scope
            && operation.get("prefix").map(String::as_str) == Some(self.run_prefix.as_str())
        {
            let mut parsed = Url::parse(&request.uri().to_string()).map_err(|_| denied())?;
            let pairs: Vec<_> = parsed
                .query_pairs()
                .map(|(key, value)| {
                    let key = key.into_owned();
                    let value = value.into_owned();
                    (
                        key.clone(),
                        if key == "prefix" {
                            format!("{value}/")
                        } else {
                            value
                        },
                    )
                })
                .collect();
            parsed.query_pairs_mut().clear().extend_pairs(pairs.iter());
            *request.uri_mut() = parsed.as_str().parse().map_err(|_| denied())?;
        }
        let batch_scope = path == container_path
            && request.method().as_str() == "POST"
            && blob_batch_is_run_scoped(
                &request,
                &self.account,
                &self.container,
                &self.run_prefix,
                &self.token,
            );
        let object_scope = path.starts_with(&prefix) && path.len() > prefix.len();
        let in_scope = list_scope || batch_scope || object_scope;
        if OffsetDateTime::now_utc() >= self.token.expires
            || request.headers().contains_key("authorization")
            || uri.scheme_str() != Some("https")
            || uri.authority().map(|a| a.as_str()) != Some(host.as_str())
            || !in_scope
            || !path
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'/' | b'-' | b'_' | b'.'))
            || path.split('/').any(|s| s == "." || s == "..")
        {
            return Err(denied());
        }
        let mut response = self.inner.execute(request).await.map_err(|_| denied())?;
        // Never expose provider error bodies or reflected secret-bearing headers.
        if response.headers().values().any(|h| {
            h.to_str().is_ok_and(|v| {
                v.contains(&self.token.signature)
                    || v.contains(&self.token.encoded_signature)
                    || v.contains(&self.token.raw)
            })
        }) {
            return Err(denied());
        }
        if !response.status().is_success() {
            *response.body_mut() = Vec::<u8>::new().into();
            response.headers_mut().remove("content-length");
        }
        Ok(response)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::{stream, TryStreamExt};
    use slatedb::object_store::{
        self as os,
        azure::MicrosoftAzureBuilder,
        client::{HttpResponse, HttpService},
        path::Path,
        ObjectStore, PutMode, PutOptions, RetryConfig,
    };
    use std::{
        os::unix::fs::DirBuilderExt,
        sync::{
            atomic::{AtomicUsize, Ordering},
            Mutex,
        },
    };
    const RUN: &str = "05ee9f39-ef2b-4a88-b75c-942a5c8a84f6";
    const MARKER: &str = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=";
    fn token(now: OffsetDateTime) -> String {
        let fmt = |v: OffsetDateTime| v.format(&Rfc3339).unwrap();
        let start = fmt(now - Duration::minutes(1));
        let end = fmt(now + Duration::hours(1));
        format!("sp=rcwdl&st={start}&se={end}&spr=https&sv=2023-11-03&sr=c&sig=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA%3D&skoid=4fb2d0b1-1f54-4848-8335-f3e1e0cbfa11&sktid=11812061-9aa7-4ef9-850c-1fa5c8e41983&skt={start}&ske={end}&sks=b&skv=2023-11-03")
    }
    #[test]
    fn token_validation_rejects_wrong_scope_expiry_and_ambiguity() {
        let now = OffsetDateTime::now_utc();
        let good = token(now);
        assert!(SasToken::parse(&good, now).is_ok());
        let start = (now - Duration::minutes(2))
            .replace_second(0)
            .unwrap()
            .replace_nanosecond(0)
            .unwrap();
        let end = (now + Duration::hours(1))
            .replace_second(0)
            .unwrap()
            .replace_nanosecond(0)
            .unwrap();
        let rfc3339 = |value: OffsetDateTime| value.format(&Rfc3339).unwrap();
        let minute = |value: OffsetDateTime| format!("{}Z", &rfc3339(value)[..16]);
        let minute_precision = format!(
            "sp=rcwdl&st={}&se={}&spr=https&sv=2023-11-03&sr=c&sig=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA%3D&skoid=4fb2d0b1-1f54-4848-8335-f3e1e0cbfa11&sktid=11812061-9aa7-4ef9-850c-1fa5c8e41983&skt={}&ske={}&sks=b&skv=2023-11-03",
            minute(start),
            minute(end),
            rfc3339(start),
            rfc3339(end)
        );
        assert!(SasToken::parse(&minute_precision, now).is_ok());
        for bad in [
            good.replace("sr=c", "sr=b"),
            good.replace("spr=https", "spr=https%2Chttp"),
            good.replace("sp=rcwdl", "sp=rcwdlx"),
            format!("{good}&sr=c"),
            good.replace("sks=b", "sks=f"),
            good.replace("%3D", "%XX"),
            good.replace("sktid=", "other="),
            token(now - Duration::hours(2)),
            token(now + Duration::hours(2)),
        ] {
            let err = SasToken::parse(&bad, now).err().unwrap();
            assert!(!format!("{err:?}").contains(MARKER));
        }
    }
    #[derive(Debug)]
    struct FakeConnector {
        calls: Arc<AtomicUsize>,
        uris: Arc<Mutex<Vec<String>>>,
        status: u16,
        reflected: String,
    }
    impl HttpConnector for FakeConnector {
        fn connect(&self, _: &ClientOptions) -> Result<HttpClient> {
            Ok(HttpClient::new(Fake {
                calls: self.calls.clone(),
                uris: self.uris.clone(),
                status: self.status,
                reflected: self.reflected.clone(),
            }))
        }
    }
    #[derive(Debug)]
    struct Fake {
        calls: Arc<AtomicUsize>,
        uris: Arc<Mutex<Vec<String>>>,
        status: u16,
        reflected: String,
    }
    #[async_trait]
    impl HttpService for Fake {
        async fn call(&self, request: HttpRequest) -> std::result::Result<HttpResponse, HttpError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.uris.lock().unwrap().push(request.uri().to_string());
            assert!(request.headers().contains_key("x-ms-version"));
            let mut response = HttpResponse::new(self.reflected.as_bytes().to_vec().into());
            *response.status_mut() = self.status.try_into().unwrap();
            response
                .headers_mut()
                .insert("etag", "\"v1\"".parse().unwrap());
            Ok(response)
        }
    }
    #[derive(Debug)]
    struct BatchFakeConnector {
        calls: Arc<AtomicUsize>,
        requests: Arc<Mutex<Vec<(String, Vec<u8>)>>>,
    }
    impl HttpConnector for BatchFakeConnector {
        fn connect(&self, _: &ClientOptions) -> Result<HttpClient> {
            Ok(HttpClient::new(BatchFake {
                calls: self.calls.clone(),
                requests: self.requests.clone(),
            }))
        }
    }
    #[derive(Debug)]
    struct BatchFake {
        calls: Arc<AtomicUsize>,
        requests: Arc<Mutex<Vec<(String, Vec<u8>)>>>,
    }
    #[async_trait]
    impl HttpService for BatchFake {
        async fn call(&self, request: HttpRequest) -> std::result::Result<HttpResponse, HttpError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.requests.lock().unwrap().push((
                request.uri().to_string(),
                request.body().as_bytes().unwrap().to_vec(),
            ));
            let mut response = HttpResponse::new(Vec::<u8>::new().into());
            *response.status_mut() = 412.try_into().unwrap();
            Ok(response)
        }
    }
    fn directory() -> std::path::PathBuf {
        let root = std::fs::canonicalize(std::env::temp_dir())
            .unwrap()
            .join(format!("g02-sas-{}", uuid::Uuid::new_v4()));
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&root)
            .unwrap();
        root
    }
    #[test]
    fn configured_sas_store_caps_before_metrics_and_transport() {
        const CHILD: &str = "ROCKSTREAM_G02_SAS_BUDGET_TEST_CHILD";
        if std::env::var(CHILD).as_deref() == Ok("1") {
            let calls = Arc::new(AtomicUsize::new(0));
            let metrics = Arc::new(crate::http_metrics::HttpMetrics::default());
            let store = crate::store_from_env(
                metrics.clone(),
                Arc::new(std::sync::atomic::AtomicBool::new(false)),
                None,
                None,
                Some(Arc::new(FakeConnector {
                    calls: calls.clone(),
                    uris: Arc::default(),
                    status: 412,
                    reflected: String::new(),
                })),
            )
            .unwrap();
            let runtime = tokio::runtime::Runtime::new().unwrap();
            runtime.block_on(async {
                let path = Path::from("probe");
                for (value, expected_calls) in [("xx", 0), ("x", 1), ("x", 1)] {
                    let result = store
                        .put_opts(&path, value.into(), PutMode::Create.into())
                        .await;
                    assert!(result.is_err());
                    assert_eq!(calls.load(Ordering::SeqCst), expected_calls);
                    assert_eq!(
                        metrics
                            .class_snapshot()
                            .iter()
                            .map(|row| row.attempts)
                            .sum::<u64>(),
                        expected_calls as u64,
                    );
                }
            });
            return;
        }

        use std::os::unix::fs::PermissionsExt;
        let root = directory();
        let credential = root.join("token");
        std::fs::write(&credential, token(OffsetDateTime::now_utc())).unwrap();
        std::fs::set_permissions(&credential, std::fs::Permissions::from_mode(0o600)).unwrap();
        let journal = root.join("journal");
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&journal)
            .unwrap();
        let result = std::process::Command::new(std::env::current_exe().unwrap())
            .env_clear()
            .args([
                "--exact",
                "sas_auth::tests::configured_sas_store_caps_before_metrics_and_transport",
            ])
            .env(CHILD, "1")
            .env("ROCKSTREAM_G02_BACKEND", "azure")
            .env("ROCKSTREAM_G02_AZURE_AUTH", "delegation-sas")
            .env("ROCKSTREAM_G02_AZURE_SAS_FILE", credential)
            .env("ROCKSTREAM_G02_JOURNAL_DIR", journal)
            .env("ROCKSTREAM_G02_RUN_ID", RUN)
            .env("ROCKSTREAM_G02_WORKER_MAX_ATTEMPTS", "1")
            .env("ROCKSTREAM_G02_WORKER_MAX_BODY_BYTES", "1")
            .env(
                "ROCKSTREAM_G02_WORKER_MAX_RESPONSE_BYTES_PER_ATTEMPT",
                "1024",
            )
            .env("AZURE_STORAGE_ACCOUNT", crate::azure_target::ACCOUNT)
            .env("AZURE_STORAGE_CONTAINER", crate::azure_target::CONTAINER)
            .output();
        std::fs::remove_dir_all(root).unwrap();
        let result = result.unwrap();
        assert!(
            result.status.success(),
            "{} {}",
            String::from_utf8_lossy(&result.stdout),
            String::from_utf8_lossy(&result.stderr)
        );
    }
    #[tokio::test]
    async fn sdk_attaches_sas_below_journal_and_redacts_status_errors() {
        let root = directory();
        let now = OffsetDateTime::now_utc();
        let raw = token(now);
        let sas = Arc::new(SasToken::parse(&raw, now).unwrap());
        let run = uuid::Uuid::parse_str(RUN).unwrap();
        let container = format!("rockstream-g02-{RUN}");
        let calls = Arc::new(AtomicUsize::new(0));
        let uris = Arc::new(Mutex::new(Vec::new()));
        let transport = SasConnector {
            inner: Arc::new(FakeConnector {
                calls: calls.clone(),
                uris: uris.clone(),
                status: 412,
                reflected: raw.clone(),
            }),
            token: sas,
            account: "testaccount".into(),
            container: container.clone(),
            run_prefix: format!("rockstream-g02-{RUN}"),
        };
        let sas_query_pairs = transport.token.query_pairs();
        let journal =
            Arc::new(crate::mutation_journal::MutationJournal::create(&root, run).unwrap());
        let metrics = Arc::new(crate::http_metrics::HttpMetrics::default());
        let connection = crate::mutation_journal::JournalConnector {
            inner: Arc::new(crate::http_metrics::CountingConnector {
                inner: Arc::new(transport),
                metrics: metrics.clone(),
            }),
            journal: journal.clone(),
            force_ambiguous: true,
        };
        let store = MicrosoftAzureBuilder::new()
            .with_account("testaccount")
            .with_container_name(container)
            .with_sas_authorization(sas_query_pairs)
            .with_retry(RetryConfig {
                max_retries: 0,
                ..Default::default()
            })
            .with_http_connector(connection)
            .build()
            .unwrap();
        let store = crate::sas_redact::RedactedStore(Arc::new(store));
        let result = store
            .put_opts(
                &Path::from(format!("rockstream-g02-{RUN}/x")),
                "x".into(),
                PutOptions {
                    mode: PutMode::Create,
                    ..Default::default()
                },
            )
            .await;
        assert!(matches!(result, Err(os::Error::AlreadyExists { .. })));
        let err = result.unwrap_err();
        let display = format!("{err:?} {err}");
        assert!(!display.contains(MARKER) && !display.contains(&raw));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        let wire = uris.lock().unwrap();
        assert!(wire[0].contains("sr=c") && wire[0].contains("sig="));
        drop(wire);
        drop(store);
        drop(journal);
        let file = std::fs::read_dir(&root)
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        let text = std::fs::read_to_string(file).unwrap();
        assert!(text.contains("\"state\":\"ambiguous\""));
        assert!(!text.contains(MARKER) && !text.contains(&raw) && !text.contains("sig="));
        assert!(
            metrics
                .class_snapshot()
                .iter()
                .map(|x| x.attempts)
                .sum::<u64>()
                == 1
        );
        std::fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn blob_batch_delete_attaches_each_sas_and_stays_in_run_prefix() {
        let now = OffsetDateTime::now_utc();
        let sas = Arc::new(SasToken::parse(&token(now), now).unwrap());
        let query_pairs = sas.query_pairs();
        let container = format!("rockstream-g02-{RUN}");
        let calls = Arc::new(AtomicUsize::new(0));
        let requests = Arc::new(Mutex::new(Vec::new()));
        let connector = SasConnector {
            inner: Arc::new(BatchFakeConnector {
                calls: calls.clone(),
                requests: requests.clone(),
            }),
            token: sas.clone(),
            account: "testaccount".into(),
            container: container.clone(),
            run_prefix: format!("rockstream-g02-{RUN}"),
        };
        let store = MicrosoftAzureBuilder::new()
            .with_account("testaccount")
            .with_container_name(container.clone())
            .with_sas_authorization(query_pairs)
            .with_retry(RetryConfig {
                max_retries: 0,
                ..Default::default()
            })
            .with_http_connector(connector)
            .build()
            .unwrap();
        let store = os::prefix::PrefixStore::new(
            Arc::new(store),
            Path::from(format!("rockstream-g02-{RUN}")),
        );
        let deleted = store
            .delete_stream(Box::pin(stream::iter(
                (0..32).map(|index| Ok(Path::from(format!("object-{index:03}")))),
            )))
            .try_collect::<Vec<_>>()
            .await;
        assert!(deleted.is_err());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        let (uri, body) = requests.lock().unwrap().pop().unwrap();
        assert!(
            body.len() <= 131_072,
            "SDK max batch exceeds worker body cap"
        );
        assert!(uri.contains("comp=batch") && uri.contains("sig="));
        let body_text = String::from_utf8_lossy(&body);
        assert!(body_text.contains(&format!(
            "DELETE /{container}/rockstream-g02-{RUN}/object-000?"
        )));
        assert!(body_text.contains(&format!(
            "DELETE /{container}/rockstream-g02-{RUN}/object-031?"
        )));
        assert!(String::from_utf8_lossy(&body).contains("sig="));

        let make_request = |uri: &str, body: Vec<u8>| {
            let mut request = HttpRequest::new(body.into());
            *request.method_mut() = "POST".parse().unwrap();
            *request.uri_mut() = uri.parse().unwrap();
            let boundary = {
                let first = request
                    .body()
                    .as_bytes()
                    .unwrap()
                    .split(|byte| *byte == b'\n')
                    .next()
                    .unwrap();
                std::str::from_utf8(&first[2..first.len() - 1])
                    .unwrap()
                    .to_owned()
            };
            let length = request.body().content_length().to_string();
            request.headers_mut().insert(
                "content-type",
                format!("multipart/mixed; boundary={boundary}")
                    .parse()
                    .unwrap(),
            );
            request
                .headers_mut()
                .insert("content-length", length.parse().unwrap());
            request
        };
        let valid = make_request(&uri, body.clone());
        assert!(blob_batch_is_run_scoped(
            &valid,
            "testaccount",
            &container,
            &format!("rockstream-g02-{RUN}"),
            &sas,
        ));
        let target = format!("rockstream-g02-{RUN}/object-000");
        let foreign = body
            .windows(target.len())
            .position(|window| window == target.as_bytes())
            .unwrap();
        let mut foreign_body = body.clone();
        let replacement = format!("rockstream-g03-{RUN}/object-000");
        assert_eq!(target.len(), replacement.len());
        foreign_body[foreign..foreign + target.len()].copy_from_slice(replacement.as_bytes());
        let invalid = make_request(&uri, foreign_body);
        assert!(!blob_batch_is_run_scoped(
            &invalid,
            "testaccount",
            &container,
            &format!("rockstream-g02-{RUN}"),
            &sas,
        ));
        let guarded = SasConnector {
            inner: Arc::new(BatchFakeConnector {
                calls: calls.clone(),
                requests: requests.clone(),
            }),
            token: sas.clone(),
            account: "testaccount".into(),
            container: container.clone(),
            run_prefix: format!("rockstream-g02-{RUN}"),
        }
        .connect(&ClientOptions::default())
        .unwrap();
        assert!(guarded.execute(invalid).await.is_err());
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        let large_calls = Arc::new(AtomicUsize::new(0));
        let large_requests = Arc::new(Mutex::new(Vec::new()));
        let large_store = MicrosoftAzureBuilder::new()
            .with_account("testaccount")
            .with_container_name(container.clone())
            .with_sas_authorization(sas.query_pairs())
            .with_retry(RetryConfig {
                max_retries: 0,
                ..Default::default()
            })
            .with_http_connector(BatchFakeConnector {
                calls: large_calls.clone(),
                requests: large_requests.clone(),
            })
            .build()
            .unwrap();
        let large_store = os::prefix::PrefixStore::new(
            Arc::new(large_store),
            Path::from(format!("rockstream-g02-{RUN}")),
        );
        let _ = large_store
            .delete_stream(Box::pin(stream::iter(
                (0..256).map(|index| Ok(Path::from(format!("object-{index:03}")))),
            )))
            .try_collect::<Vec<_>>()
            .await;
        assert_eq!(large_calls.load(Ordering::SeqCst), 1);
        let (large_uri, large_body) = large_requests.lock().unwrap().pop().unwrap();
        assert!(large_body.len() > 131_072);
        assert_eq!(
            String::from_utf8_lossy(&large_body)
                .matches("DELETE /")
                .count(),
            256
        );
        let too_large = make_request(&large_uri, large_body);
        assert!(!blob_batch_is_run_scoped(
            &too_large,
            "testaccount",
            &container,
            &format!("rockstream-g02-{RUN}"),
            &sas,
        ));
        let blocked_calls = Arc::new(AtomicUsize::new(0));
        let blocked = SasConnector {
            inner: Arc::new(BatchFakeConnector {
                calls: blocked_calls.clone(),
                requests: Arc::new(Mutex::new(Vec::new())),
            }),
            token: sas.clone(),
            account: "testaccount".into(),
            container: container.clone(),
            run_prefix: format!("rockstream-g02-{RUN}"),
        }
        .connect(&ClientOptions::default())
        .unwrap();
        assert!(blocked.execute(too_large).await.is_err());
        assert_eq!(blocked_calls.load(Ordering::SeqCst), 0);
        let body_text = String::from_utf8(body.clone()).unwrap();
        for (before, after) in [
            ("DELETE ", "PUT___ "),
            ("sp=rcwdl", "sp=rcwdx"),
            ("?sp=", "?sx="),
        ] {
            let changed = body_text.replacen(before, after, 1);
            assert_ne!(changed, body_text);
            let invalid = make_request(&uri, changed.into_bytes());
            assert!(!blob_batch_is_run_scoped(
                &invalid,
                "testaccount",
                &container,
                &format!("rockstream-g02-{RUN}"),
                &sas,
            ));
        }
        let wrong_operation = make_request(&uri.replace("comp=batch", "comp=list"), body);
        assert!(!blob_batch_is_run_scoped(
            &wrong_operation,
            "testaccount",
            &container,
            &format!("rockstream-g02-{RUN}"),
            &sas,
        ));
    }
    #[test]
    fn token_file_requires_private_regular_nonsymlink() {
        use std::os::unix::fs::{symlink, PermissionsExt};
        let root = directory();
        let file = root.join("token");
        std::fs::write(&file, token(OffsetDateTime::now_utc())).unwrap();
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o600)).unwrap();
        assert!(SasToken::from_file(&file, OffsetDateTime::now_utc()).is_ok());
        let link = root.join("link");
        symlink(&file, &link).unwrap();
        assert!(SasToken::from_file(&link, OffsetDateTime::now_utc()).is_err());
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o644)).unwrap();
        assert!(SasToken::from_file(&file, OffsetDateTime::now_utc()).is_err());
        std::fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn run_prefix_sibling_and_existing_auth_query_are_rejected_before_dispatch() {
        let now = OffsetDateTime::now_utc();
        let calls = Arc::new(AtomicUsize::new(0));
        let uris = Arc::new(Mutex::new(Vec::new()));
        let connector = SasConnector {
            inner: Arc::new(FakeConnector {
                calls: calls.clone(),
                uris,
                status: 200,
                reflected: String::new(),
            }),
            token: Arc::new(SasToken::parse(&token(now), now).unwrap()),
            account: "testaccount".into(),
            container: "testcontainer".into(),
            run_prefix: format!("rockstream-g02-{RUN}"),
        };
        let client = connector.connect(&ClientOptions::default()).unwrap();
        for url in [
            format!("https://testaccount.blob.core.windows.net/testcontainer/rockstream-g02-{RUN}-sibling/x"),
            format!("https://other.blob.core.windows.net/testcontainer/rockstream-g02-{RUN}/x"),
            format!("http://testaccount.blob.core.windows.net/testcontainer/rockstream-g02-{RUN}/x"),
            format!("https://testaccount.blob.core.windows.net/testcontainer/rockstream-g02-{RUN}/%2e%2e/x"),
            format!("https://testaccount.blob.core.windows.net/testcontainer/rockstream-g02-{RUN}/x?sig=foo"),
        ] {
            let mut request = HttpRequest::new(Vec::<u8>::new().into());
            *request.uri_mut() = url.parse().unwrap();
            assert!(client.execute(request).await.is_err());
        }
        assert_eq!(calls.load(Ordering::SeqCst), 0);

        let mut valid = HttpRequest::new(Vec::<u8>::new().into());
        *valid.uri_mut() = format!(
            "https://testaccount.blob.core.windows.net/testcontainer/rockstream-g02-{RUN}/x"
        )
        .parse()
        .unwrap();
        valid
            .headers_mut()
            .insert("x-ms-version", "2023-11-03".parse().unwrap());
        client.execute(valid).await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }
    #[tokio::test]
    async fn container_listing_is_limited_to_the_exact_run_prefix() {
        let now = OffsetDateTime::now_utc();
        let raw = token(now);
        let calls = Arc::new(AtomicUsize::new(0));
        let uris = Arc::new(Mutex::new(Vec::new()));
        let connector = SasConnector {
            inner: Arc::new(FakeConnector {
                calls: calls.clone(),
                uris: uris.clone(),
                status: 200,
                reflected: String::new(),
            }),
            token: Arc::new(SasToken::parse(&raw, now).unwrap()),
            account: "testaccount".into(),
            container: format!("rockstream-g02-{RUN}"),
            run_prefix: format!("rockstream-g02-{RUN}"),
        };
        let client = connector.connect(&ClientOptions::default()).unwrap();
        let mut request = HttpRequest::new(Vec::<u8>::new().into());
        *request.method_mut() = "GET".parse().unwrap();
        *request.uri_mut() = format!(
            "https://testaccount.blob.core.windows.net/rockstream-g02-{RUN}?restype=container&comp=list&prefix=rockstream-g02-{RUN}&{raw}"
        )
        .parse()
        .unwrap();
        request
            .headers_mut()
            .insert("x-ms-version", "2023-11-03".parse().unwrap());
        client.execute(request).await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        let forwarded = Url::parse(&uris.lock().unwrap()[0]).unwrap();
        assert!(forwarded
            .query_pairs()
            .any(|(key, value)| { key == "prefix" && value == format!("rockstream-g02-{RUN}/") }));

        let mut sibling = HttpRequest::new(Vec::<u8>::new().into());
        *sibling.method_mut() = "GET".parse().unwrap();
        *sibling.uri_mut() = format!(
            "https://testaccount.blob.core.windows.net/rockstream-g02-{RUN}?restype=container&comp=list&prefix=rockstream-g02-{RUN}sibling&{raw}"
        )
        .parse()
        .unwrap();
        sibling
            .headers_mut()
            .insert("x-ms-version", "2023-11-03".parse().unwrap());
        assert!(client.execute(sibling).await.is_err());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }
}
