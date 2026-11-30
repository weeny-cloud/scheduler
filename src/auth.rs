use axum::http::{HeaderMap, Method, Uri};
use chrono::{NaiveDateTime, Utc};
use hmac::{Hmac, Mac};
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, percent_decode_str, utf8_percent_encode};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

type Hmac256 = Hmac<Sha256>;
const UNRESERVED: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'_')
    .remove(b'.')
    .remove(b'~');
const PATH: &AsciiSet = &UNRESERVED.remove(b'/');

fn mac(key: &[u8], message: &str) -> Hmac256 {
    let mut h = Hmac256::new_from_slice(key).expect("HMAC takes any key size");
    h.update(message.as_bytes());
    h
}

pub fn digest(body: &[u8]) -> String {
    hex::encode(Sha256::digest(body))
}

fn signature_key(secret: &str, scope: &str) -> Vec<u8> {
    let mut key = format!("AWS4{secret}").into_bytes();
    for part in scope.split('/') {
        key = mac(&key, part).finalize().into_bytes().to_vec();
    }
    key
}

fn canonical_query(query: &str) -> String {
    // SigV4 sorts the encoded name and value, retaining repeated keys and empty values.
    let mut fields: Vec<_> = query
        .split('&')
        .filter(|p| !p.is_empty())
        .map(|p| p.split_once('=').unwrap_or((p, "")))
        .collect();
    fields.sort_unstable();
    fields
        .iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("&")
}

fn canonical_path(uri: &Uri) -> String {
    // Smithy Scheduler uses double URI encoding. Path segments are decoded only by the router.
    utf8_percent_encode(uri.path(), PATH).to_string()
}

fn request_hash(
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    signed: &str,
    body_hash: &str,
) -> Option<String> {
    let mut canonical_headers = String::new();
    for name in signed.split(';') {
        let values = headers.get_all(name);
        let mut values = values.iter().map(|v| {
            Some(
                v.to_str()
                    .ok()?
                    .split_ascii_whitespace()
                    .collect::<Vec<_>>()
                    .join(" "),
            )
        });
        let first = values.next()??;
        canonical_headers.push_str(name);
        canonical_headers.push(':');
        canonical_headers.push_str(&first);
        for value in values {
            canonical_headers.push(',');
            canonical_headers.push_str(&value?);
        }
        canonical_headers.push('\n');
    }
    Some(digest(
        format!(
            "{method}\n{}\n{}\n{canonical_headers}\n{signed}\n{body_hash}",
            canonical_path(uri),
            canonical_query(uri.query().unwrap_or_default())
        )
        .as_bytes(),
    ))
}

pub fn verify<'a>(
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    body: &[u8],
    region: &str,
    secret_for: impl FnOnce(&str) -> Option<&'a str>,
) -> Option<String> {
    let header = |name| headers.get(name)?.to_str().ok();
    let auth = header("authorization")?.strip_prefix("AWS4-HMAC-SHA256 ")?;
    let fields = auth
        .split(',')
        .map(|s| s.trim().split_once('='))
        .collect::<Option<BTreeMap<_, _>>>()?;
    if fields.len() != 3
        || auth.split(',').count() != 3
        || headers.contains_key("x-amz-security-token")
    {
        return None;
    }
    let (access, scope) = fields.get("Credential")?.split_once('/')?;
    let stamp = header("x-amz-date")?;
    let time = NaiveDateTime::parse_from_str(stamp, "%Y%m%dT%H%M%SZ")
        .ok()?
        .and_utc();
    if stamp.len() != 16
        || (Utc::now() - time).num_seconds().abs() > 300
        || scope != format!("{}/{region}/scheduler/aws4_request", &stamp[..8])
    {
        return None;
    }
    let signed = fields.get("SignedHeaders")?;
    let names: Vec<_> = signed.split(';').collect();
    if names.windows(2).any(|p| p[0] >= p[1])
        || !names.contains(&"host")
        || !names.contains(&"x-amz-date")
        || names.iter().any(|name| {
            name.is_empty()
                || !name
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        })
    {
        return None;
    }
    let body_hash = digest(body);
    if headers.contains_key("x-amz-content-sha256") && header("x-amz-content-sha256")? != body_hash
    {
        return None;
    }
    let hash = request_hash(method, uri, headers, signed, &body_hash)?;
    let to_sign = format!("AWS4-HMAC-SHA256\n{stamp}\n{scope}\n{hash}");
    let sig = hex::decode(fields.get("Signature")?).ok()?;
    mac(&signature_key(secret_for(access)?, scope), &to_sign)
        .verify_slice(&sig)
        .ok()?;
    Some(access.to_owned())
}

pub fn sign_json(
    url: &reqwest::Url,
    credentials: &crate::model::AwsCredentials,
    region: &str,
    service: &str,
    target: &str,
    body: &[u8],
) -> anyhow::Result<HeaderMap> {
    let stamp = Utc::now().format("%Y%m%dT%H%M%SZ").to_string();
    let scope = format!("{}/{region}/{service}/aws4_request", &stamp[..8]);
    let mut headers = HeaderMap::new();
    let host = &url[url::Position::BeforeHost..url::Position::AfterPort];
    headers.insert("host", host.parse()?);
    headers.insert(
        "content-type",
        if service == "events" {
            "application/x-amz-json-1.1"
        } else {
            "application/x-amz-json-1.0"
        }
        .parse()?,
    );
    headers.insert("x-amz-date", stamp.parse()?);
    headers.insert("x-amz-target", target.parse()?);
    let mut signed = "content-type;host;x-amz-date;x-amz-target";
    if let Some(token) = &credentials.session_token {
        headers.insert("x-amz-security-token", token.parse()?);
        signed = "content-type;host;x-amz-date;x-amz-security-token;x-amz-target";
    }
    let hash = request_hash(
        &Method::POST,
        &url.as_str().parse()?,
        &headers,
        signed,
        &digest(body),
    )
    .ok_or_else(|| anyhow::anyhow!("invalid AWS signing headers"))?;
    let to_sign = format!("AWS4-HMAC-SHA256\n{stamp}\n{scope}\n{hash}");
    let signature = hex::encode(
        mac(&signature_key(&credentials.secret_key, &scope), &to_sign)
            .finalize()
            .into_bytes(),
    );
    headers.insert(
        "authorization",
        format!(
            "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed}, Signature={signature}",
            credentials.access_key
        )
        .parse()?,
    );
    Ok(headers)
}

pub fn decode(input: &str) -> Option<String> {
    percent_decode_str(input)
        .decode_utf8()
        .ok()
        .map(|v| v.into_owned())
}
