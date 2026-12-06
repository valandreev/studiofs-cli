//! `redis://` / `rediss://` endpoint parsing and secret redaction.

use std::fmt;
use std::path::{Path, PathBuf};

use zeroize::Zeroizing;

use super::{RedisTransportError, RedisTransportResult};

/// Default Redis TCP port.
const DEFAULT_PORT: u16 = 6379;
/// The only accepted query parameter, and only on `rediss://`.
const TLS_CA_FILE: &str = "tls_ca_file";
const SCHEME_MESSAGE: &str = "only redis:// and rediss:// standalone endpoints are supported; \
     Sentinel and Cluster are not";
const DB_MESSAGE: &str = "database index must be a non-negative decimal integer in the path";
const UNSUPPORTED_QUERY_MESSAGE: &str = "unsupported query parameter; only tls_ca_file is accepted";

/// Whether the connection uses TLS (`rediss://`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RedisTlsMode {
    /// Plain TCP (`redis://`).
    Disabled,
    /// TLS with full certificate validation (`rediss://`).
    Enabled,
}

/// Parsed standalone Redis-compatible endpoint.
///
/// `Display` and `Debug` never reveal the password.
#[derive(Clone)]
pub struct RedisEndpoint {
    host: String,
    port: u16,
    username: Option<String>,
    password: Option<Zeroizing<String>>,
    db: i64,
    tls: RedisTlsMode,
    ca_file: Option<PathBuf>,
}

impl RedisEndpoint {
    /// Parses a `redis://` or `rediss://` URL. Errors never echo the input.
    pub fn parse(url: &str) -> RedisTransportResult<Self> {
        let parsed =
            url::Url::parse(url).map_err(|_| invalid("URL could not be parsed".to_owned()))?;
        let tls = tls_mode(parsed.scheme())?;
        if parsed.fragment().is_some() {
            return Err(invalid("URL fragments are not supported".to_owned()));
        }
        let username = match decode(parsed.username())? {
            name if name.is_empty() => None,
            name => Some(name),
        };
        let password = match parsed.password() {
            Some(raw) if !raw.is_empty() => Some(Zeroizing::new(decode(raw)?)),
            _ => None,
        };
        Ok(Self {
            host: host(&parsed)?,
            port: parsed.port().unwrap_or(DEFAULT_PORT),
            username,
            password,
            db: db_index(parsed.path())?,
            tls,
            ca_file: query_ca_file(parsed.query(), tls)?,
        })
    }

    /// Host name or IP literal (without IPv6 brackets).
    #[must_use]
    pub fn host(&self) -> &str {
        &self.host
    }

    /// TCP port.
    #[must_use]
    pub const fn port(&self) -> u16 {
        self.port
    }

    /// ACL username, if configured.
    #[must_use]
    pub fn username(&self) -> Option<&str> {
        self.username.as_deref()
    }

    /// Logical database index.
    #[must_use]
    pub const fn db(&self) -> i64 {
        self.db
    }

    /// TLS mode.
    #[must_use]
    pub const fn tls(&self) -> RedisTlsMode {
        self.tls
    }

    /// Extra PEM CA bundle trusted in addition to `webpki-roots`.
    #[must_use]
    pub fn ca_file(&self) -> Option<&Path> {
        self.ca_file.as_deref()
    }

    /// Password for the AUTH handshake. Crate-private so it cannot leak through the API.
    pub(crate) fn password(&self) -> Option<&str> {
        self.password.as_deref().map(String::as_str)
    }

    /// Connection info for `redis-rs` (RESP2, db, username, password).
    pub(crate) fn connection_info(&self) -> redis::RedisConnectionInfo {
        let mut info = redis::RedisConnectionInfo::default()
            .set_db(self.db)
            .set_protocol(redis::ProtocolVersion::RESP2);
        if let Some(username) = self.username() {
            info = info.set_username(username);
        }
        if let Some(password) = self.password() {
            info = info.set_password(password);
        }
        info
    }
}

impl fmt::Display for RedisEndpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let scheme = match self.tls {
            RedisTlsMode::Disabled => "redis",
            RedisTlsMode::Enabled => "rediss",
        };
        write!(f, "{scheme}://")?;
        if let Some(username) = &self.username {
            write!(f, "{username}@")?;
        }
        if self.host.contains(':') {
            write!(f, "[{}]", self.host)?;
        } else {
            f.write_str(&self.host)?;
        }
        write!(f, ":{}/{}", self.port, self.db)
    }
}

impl fmt::Debug for RedisEndpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let password: Option<&str> = self.password.as_ref().map(|_| "<redacted>");
        f.debug_struct("RedisEndpoint")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("username", &self.username)
            .field("password", &password)
            .field("db", &self.db)
            .field("tls", &self.tls)
            .field("ca_file", &self.ca_file)
            .finish()
    }
}

fn invalid(message: String) -> RedisTransportError {
    RedisTransportError::InvalidEndpoint(message)
}

fn tls_mode(scheme: &str) -> RedisTransportResult<RedisTlsMode> {
    match scheme {
        "redis" => Ok(RedisTlsMode::Disabled),
        "rediss" => Ok(RedisTlsMode::Enabled),
        _ => Err(invalid(SCHEME_MESSAGE.to_owned())),
    }
}

fn host(parsed: &url::Url) -> RedisTransportResult<String> {
    let host = parsed
        .host_str()
        .map(|h| h.trim_start_matches('[').trim_end_matches(']'))
        .filter(|h| !h.is_empty())
        .ok_or_else(|| invalid("host is required".to_owned()))?;
    Ok(host.to_owned())
}

/// Maps the URL path to a database index: empty or `/` is 0, `/N` is N.
fn db_index(path: &str) -> RedisTransportResult<i64> {
    if path.is_empty() || path == "/" {
        return Ok(0);
    }
    path.strip_prefix('/')
        .filter(|digits| !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()))
        .and_then(|digits| digits.parse::<i64>().ok())
        .ok_or_else(|| invalid(DB_MESSAGE.to_owned()))
}

/// Accepts only `tls_ca_file=<path>`, and only on `rediss://`.
fn query_ca_file(query: Option<&str>, tls: RedisTlsMode) -> RedisTransportResult<Option<PathBuf>> {
    let mut ca_file = None;
    for pair in query.unwrap_or("").split('&').filter(|p| !p.is_empty()) {
        let (raw_key, raw_value) = pair.split_once('=').unwrap_or((pair, ""));
        // The key is never echoed: it may be a secret typed into the wrong slot.
        if decode(raw_key)? != TLS_CA_FILE {
            return Err(invalid(UNSUPPORTED_QUERY_MESSAGE.to_owned()));
        }
        if tls == RedisTlsMode::Disabled {
            return Err(invalid("tls_ca_file requires rediss://".to_owned()));
        }
        if ca_file.is_some() {
            return Err(invalid("tls_ca_file must not be repeated".to_owned()));
        }
        let value = decode(raw_value)?;
        if value.is_empty() {
            return Err(invalid("tls_ca_file must not be empty".to_owned()));
        }
        ca_file = Some(PathBuf::from(value));
    }
    Ok(ca_file)
}

/// Percent-decodes `input` as UTF-8. Rejects malformed escapes and non-UTF-8 output.
fn decode(input: &str) -> RedisTransportResult<String> {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while let Some(&byte) = bytes.get(index) {
        if byte == b'%' {
            let high = bytes.get(index + 1).copied().and_then(hex_value);
            let low = bytes.get(index + 2).copied().and_then(hex_value);
            match (high, low) {
                (Some(high), Some(low)) => out.push(high << 4 | low),
                _ => return Err(invalid("malformed percent-encoding".to_owned())),
            }
            index += 3;
        } else {
            out.push(byte);
            index += 1;
        }
    }
    String::from_utf8(out).map_err(|_| invalid("percent-encoded value is not UTF-8".to_owned()))
}

const fn hex_value(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SECRET: &str = "s3cr3t-pa55";

    fn parse_err(url: &str) -> RedisTransportError {
        RedisEndpoint::parse(url).expect_err("URL should be rejected")
    }

    fn assert_no_secret(text: &str) {
        assert!(!text.contains(SECRET), "leaked secret in: {text}");
    }

    #[test]
    fn accepts_both_schemes_with_default_port() {
        let plain = RedisEndpoint::parse("redis://cache.local").expect("redis parses");
        assert_eq!(plain.tls(), RedisTlsMode::Disabled);
        assert_eq!(plain.host(), "cache.local");
        assert_eq!(plain.port(), 6379);
        assert_eq!(plain.db(), 0);
        assert_eq!(plain.username(), None);
        assert_eq!(plain.password(), None);

        let tls = RedisEndpoint::parse("rediss://cache.local:6380/").expect("rediss parses");
        assert_eq!(tls.tls(), RedisTlsMode::Enabled);
        assert_eq!(tls.port(), 6380);
        assert_eq!(tls.db(), 0);
    }

    #[test]
    fn strips_ipv6_brackets() {
        let endpoint = RedisEndpoint::parse("redis://[::1]:6400/2").expect("IPv6 parses");
        assert_eq!(endpoint.host(), "::1");
        assert_eq!(endpoint.port(), 6400);
        assert_eq!(endpoint.to_string(), "redis://[::1]:6400/2");
    }

    #[test]
    fn parses_username_and_password() {
        let endpoint =
            RedisEndpoint::parse(&format!("rediss://app:{SECRET}@cache.local/3")).expect("parses");
        assert_eq!(endpoint.username(), Some("app"));
        assert_eq!(endpoint.password(), Some(SECRET));
        assert_eq!(endpoint.db(), 3);
    }

    #[test]
    fn accepts_password_without_username() {
        let endpoint =
            RedisEndpoint::parse(&format!("redis://:{SECRET}@cache.local")).expect("parses");
        assert_eq!(endpoint.username(), None);
        assert_eq!(endpoint.password(), Some(SECRET));
    }

    #[test]
    fn percent_decodes_credentials() {
        let endpoint =
            RedisEndpoint::parse("redis://us%40er:p%40ss%3Aw%25rd@cache.local").expect("parses");
        assert_eq!(endpoint.username(), Some("us@er"));
        assert_eq!(endpoint.password(), Some("p@ss:w%rd"));
    }

    #[test]
    fn percent_decoder_handles_escapes() {
        assert_eq!(decode("a%40b%3a%2F").expect("decodes"), "a@b:/");
        assert_eq!(decode("plain").expect("decodes"), "plain");
        assert!(decode("%zz").is_err());
        assert!(decode("%4").is_err());
        assert!(decode("%").is_err());
        assert!(decode("%FF").is_err(), "non-UTF-8 output must be rejected");
    }

    #[test]
    fn validates_db_index() {
        assert_eq!(RedisEndpoint::parse("redis://h/0").expect("parses").db(), 0);
        assert_eq!(
            RedisEndpoint::parse("redis://h/15").expect("parses").db(),
            15
        );
        for bad in [
            "redis://h/-1",
            "redis://h/x",
            "redis://h/1/2",
            "redis://h/+1",
            "redis://h//",
        ] {
            assert!(
                matches!(parse_err(bad), RedisTransportError::InvalidEndpoint(_)),
                "{bad}"
            );
        }
    }

    #[test]
    fn accepts_tls_ca_file_only_on_rediss() {
        let endpoint =
            RedisEndpoint::parse("rediss://h/?tls_ca_file=%2Fetc%2Fca%20x.pem").expect("parses");
        assert_eq!(endpoint.ca_file(), Some(Path::new("/etc/ca x.pem")));

        let err = parse_err("redis://h/?tls_ca_file=/etc/ca.pem");
        assert!(matches!(err, RedisTransportError::InvalidEndpoint(_)));
    }

    #[test]
    fn rejects_duplicate_and_empty_ca_file() {
        assert!(RedisEndpoint::parse("rediss://h/?tls_ca_file=a&tls_ca_file=b").is_err());
        assert!(RedisEndpoint::parse("rediss://h/?tls_ca_file=").is_err());
    }

    #[test]
    fn rejects_unknown_parameter_without_leaking_value() {
        let err = parse_err("rediss://h/?insecure=true");
        assert_eq!(
            err,
            RedisTransportError::InvalidEndpoint(
                "unsupported query parameter; only tls_ca_file is accepted".to_owned()
            )
        );
        assert!(!err.to_string().contains("insecure"));
        let leaked = parse_err(&format!("rediss://h/?{SECRET}=1"));
        assert_no_secret(&leaked.to_string());
        assert_no_secret(&format!("{leaked:?}"));
        let leaked = parse_err(&format!("rediss://h/?protocol={SECRET}"));
        assert_no_secret(&leaked.to_string());
        assert!(!leaked.to_string().contains("protocol"));
    }

    #[test]
    fn rejects_unsupported_schemes_and_fragments() {
        for url in [
            "redis+unix:///var/run/redis.sock",
            "unix:///tmp/redis.sock",
            "redis+sentinel://h:26379",
            "valkey://h",
            "http://h",
        ] {
            let err = parse_err(url);
            assert_eq!(
                err,
                RedisTransportError::InvalidEndpoint(SCHEME_MESSAGE.to_owned())
            );
        }
        assert!(RedisEndpoint::parse("redis://h/#frag").is_err());
    }

    #[test]
    fn rejects_missing_host() {
        assert!(RedisEndpoint::parse("redis:///0").is_err());
        assert!(RedisEndpoint::parse("redis://").is_err());
    }

    #[test]
    fn display_and_debug_and_errors_never_leak_secrets() {
        let ca = "rediss://app:s3cr3t-pa55@cache.local:6380/4?tls_ca_file=/secret/ca.pem";
        let endpoint = RedisEndpoint::parse(ca).expect("parses");
        let display = endpoint.to_string();
        assert_eq!(display, "rediss://app@cache.local:6380/4");
        assert_no_secret(&display);
        assert!(!display.contains("ca.pem"));

        let debug = format!("{endpoint:?}");
        assert_no_secret(&debug);
        assert!(debug.contains("<redacted>"));

        let bad_inputs = [
            format!("redis+unix://:{SECRET}@h"),
            format!("redis://app:{SECRET}@h/x"),
            format!("redis://app:{SECRET}@h/?bogus={SECRET}"),
            format!("redis://app:{SECRET}@h/?tls_ca_file=/x.pem"),
            format!("redis://app:{SECRET}@h/%zz"),
            format!("redis://app:{SECRET}@h:99999"),
        ];
        for input in &bad_inputs {
            let err = parse_err(input);
            assert_no_secret(&err.to_string());
            assert_no_secret(&format!("{err:?}"));
        }
    }

    #[test]
    fn connection_info_carries_auth_and_db() {
        let endpoint = RedisEndpoint::parse(&format!("rediss://app:{SECRET}@h/7")).expect("parses");
        let info = endpoint.connection_info();
        assert_eq!(info.db(), 7);
        assert_eq!(info.username(), Some("app"));
        assert_eq!(info.password(), Some(SECRET));
        assert_eq!(info.protocol(), redis::ProtocolVersion::RESP2);
    }
}
