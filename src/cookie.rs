//! The cookies the API sends back (`Set-Cookie`): which URL each one goes to, and when it
//! stops being sent.
//!
//! It is a small jar, not a browser's: one cookie per `Set-Cookie` header, `Domain`, `Path`,
//! `Secure`, `Expires` and `Max-Age` followed as RFC 6265 writes them (a cookie without
//! `Domain` is host-only, an IP host only ever matches itself, a domain the request host is
//! not part of is ignored, `__Host-` and `__Secure-` names are checked), and a cookie that
//! cannot be read is skipped. Nothing is read from or written to a disk, and a cookie without
//! an `Expires`/`Max-Age` lives as long as the client.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use url::Url;

/// A cookie the API sent with `Set-Cookie`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Cookie {
    name: String,
    value: String,
    /// The host it goes back to, lowercase and without a leading dot.
    domain: String,
    /// Whether a subdomain of `domain` gets it too: only a cookie with `Domain=` does. One
    /// without it (`__Host-` cookies among them) goes back to the host that sent it alone.
    subdomains: bool,
    /// The path it goes to (`/` when the server said nothing usable).
    path: String,
    /// Whether it only goes over https.
    secure: bool,
    /// When it stops being sent, if the server said.
    expires: Option<SystemTime>,
}

impl Cookie {
    /// The name of the cookie (the `auth` of `auth=...`).
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The value the server sent, unquoted.
    #[must_use]
    pub fn value(&self) -> &str {
        &self.value
    }

    /// The host it goes back to (lowercase, without the leading dot of a `Domain=`).
    #[must_use]
    pub fn domain(&self) -> &str {
        &self.domain
    }

    /// The path it goes to (`/` when the server did not say).
    #[must_use]
    pub fn path(&self) -> &str {
        &self.path
    }

    /// Whether it only goes over https (the `Secure` attribute).
    #[must_use]
    pub fn is_secure(&self) -> bool {
        self.secure
    }

    /// Whether it is sent to the subdomains of [`domain`](Self::domain) too: true only for a
    /// cookie with a `Domain=` attribute.
    #[must_use]
    pub fn covers_subdomains(&self) -> bool {
        self.subdomains
    }

    /// When the cookie stops being sent, if the server said (`Expires` or `Max-Age`); `None`
    /// for a session cookie, which lives as long as this client does.
    #[must_use]
    pub fn expires(&self) -> Option<SystemTime> {
        self.expires
    }

    /// Whether the cookie has outlived its `Expires`/`Max-Age` at `now`.
    #[must_use]
    pub fn is_expired(&self, now: SystemTime) -> bool {
        self.expires.is_some_and(|expires| now >= expires)
    }

    /// Whether this cookie goes to `url`: the host (and, for a cookie with `Domain=`, its
    /// subdomains), the path, and https for a `Secure` one. The port is not part of it, as
    /// RFC 6265 says.
    ///
    /// Expiry is not part of this: see [`is_expired`](Self::is_expired).
    #[must_use]
    pub fn matches(&self, url: &Url) -> bool {
        if self.secure && url.scheme() != "https" {
            return false;
        }
        let Some(host) = url.host_str() else {
            return false;
        };
        let host = host.to_ascii_lowercase();
        let host_matches = if self.subdomains {
            domain_matches(&host, &self.domain)
        } else {
            host == self.domain
        };
        host_matches && path_matches(url.path(), &self.path)
    }

    /// The `name=value` pair as it goes into a `Cookie` header.
    fn pair(&self) -> String {
        format!("{}={}", self.name, self.value)
    }
}

/// The cookies the client holds, one per name and path.
#[derive(Debug, Default)]
pub(crate) struct CookieJar {
    cookies: Vec<Cookie>,
}

impl CookieJar {
    /// Stores what one `Set-Cookie` header of an answer from `url` says.
    ///
    /// A cookie that replaces one already held (same name, domain and path) takes its place;
    /// one the server expired — or one that violates the `__Host-`/`__Secure-` rules — is not
    /// stored, and an expired one removes the cookie it names. A header that cannot be read is
    /// skipped.
    pub(crate) fn store(&mut self, url: &Url, header: &str) {
        let Some(cookie) = parse_set_cookie(url, header) else {
            return;
        };
        let same = |held: &Cookie| {
            held.name == cookie.name && held.domain == cookie.domain && held.path == cookie.path
        };
        self.cookies.retain(|held| !same(held));
        if !cookie.is_expired(SystemTime::now()) {
            self.cookies.push(cookie);
        }
    }

    /// The `Cookie` header for `url`: every cookie that matches it, longest path first, or
    /// `None` when none does.
    pub(crate) fn header_for(&self, url: &Url, now: SystemTime) -> Option<String> {
        let mut matching: Vec<&Cookie> = self
            .cookies
            .iter()
            .filter(|cookie| !cookie.is_expired(now) && cookie.matches(url))
            .collect();
        if matching.is_empty() {
            return None;
        }
        // RFC 6265: the longer the path, the sooner it goes in the header.
        matching.sort_by_key(|cookie| std::cmp::Reverse(cookie.path.len()));
        Some(
            matching
                .iter()
                .map(|cookie| cookie.pair())
                .collect::<Vec<_>>()
                .join("; "),
        )
    }

    /// Every cookie held that has not expired, in the order they were stored.
    pub(crate) fn snapshot(&self, now: SystemTime) -> Vec<Cookie> {
        self.cookies
            .iter()
            .filter(|cookie| !cookie.is_expired(now))
            .cloned()
            .collect()
    }

    /// Drops every cookie.
    pub(crate) fn clear(&mut self) {
        self.cookies.clear();
    }

    /// Whether the jar holds nothing at all.
    #[cfg(test)]
    pub(crate) fn is_empty(&self) -> bool {
        self.cookies.is_empty()
    }
}

/// Reads one `Set-Cookie` header of an answer from `url`.
///
/// `None` when it names no cookie (no `name=value`), when the cookie is for a domain the
/// request host is not part of, or when it breaks the `__Host-`/`__Secure-` rules.
fn parse_set_cookie(url: &Url, header: &str) -> Option<Cookie> {
    let mut attributes = header.split(';');
    let (name, value) = attributes.next()?.split_once('=')?;
    let name = name.trim();
    // A name is a token: no spaces, no `=`, nothing a header could not carry.
    if name.is_empty() || !name.chars().all(is_token_char) {
        return None;
    }
    let value = unquote(value.trim()).to_owned();
    let host = url.host_str()?.to_ascii_lowercase();
    let mut domain: Option<String> = None;
    let mut path: Option<String> = None;
    let mut secure = false;
    let mut expires: Option<SystemTime> = None;
    let mut max_age: Option<i64> = None;
    for attribute in attributes {
        let (key, value) = match attribute.split_once('=') {
            Some((key, value)) => (key.trim(), Some(value.trim())),
            None => (attribute.trim(), None),
        };
        match key.to_ascii_lowercase().as_str() {
            "domain" => {
                let named = value
                    .unwrap_or_default()
                    .trim_start_matches('.')
                    .trim()
                    .to_ascii_lowercase();
                if !named.is_empty() {
                    let _ = domain.replace(named);
                }
            }
            "path" => {
                let named = value.unwrap_or_default();
                // A path that does not start with `/` is no path: the default is used.
                if named.starts_with('/') {
                    let _ = path.replace(named.to_owned());
                }
            }
            "secure" => secure = true,
            "max-age" => {
                if let Some(seconds) = value.and_then(|value| value.parse::<i64>().ok()) {
                    let _ = max_age.replace(seconds);
                }
            }
            "expires" => {
                if let Some(date) = value.and_then(parse_http_date) {
                    let _ = expires.replace(date);
                }
            }
            _ => {}
        }
    }
    // `__Secure-` has to be secure, `__Host-` also has to be host-only and for `/`.
    if name.starts_with("__Secure-") && !secure {
        return None;
    }
    if name.starts_with("__Host-") && (!secure || domain.is_some() || path.as_deref() != Some("/"))
    {
        return None;
    }
    let subdomains = domain.is_some();
    let domain = match domain {
        Some(domain) => {
            // A cookie for a domain the host that sent it is not part of is not this host's.
            if !domain_matches(&host, &domain) {
                return None;
            }
            domain
        }
        None => host,
    };
    let path = path.unwrap_or_else(|| default_path(url.path()));
    // `Max-Age` wins over `Expires` (RFC 6265 5.3), and a `Max-Age` of zero or less is a
    // cookie that is already gone.
    let expires = match max_age {
        Some(0) => Some(UNIX_EPOCH),
        Some(seconds) if seconds < 0 => Some(UNIX_EPOCH),
        Some(seconds) => SystemTime::now().checked_add(Duration::from_secs(seconds as u64)),
        None => expires,
    };
    Some(Cookie {
        name: name.to_owned(),
        value,
        domain,
        subdomains,
        path,
        secure,
        expires,
    })
}

/// The `Path` of a cookie the server gave none for: the request path up to its last `/`.
fn default_path(request: &str) -> String {
    match request.rfind('/') {
        Some(index) if index > 0 => request[..index].to_owned(),
        _ => "/".to_owned(),
    }
}

/// Whether `host` is `domain` or a subdomain of it.
///
/// An IP address only matches itself, never a suffix of itself: RFC 6265's `domain-match`
/// says a suffix match needs a host name, so `Domain=0.0.1` from `127.0.0.1` is not a cookie
/// for `10.0.0.1`.
fn domain_matches(host: &str, domain: &str) -> bool {
    if is_ip(host) || is_ip(domain) {
        return host == domain;
    }
    host == domain
        || (host.len() > domain.len()
            && host.ends_with(domain)
            && host.as_bytes()[host.len() - domain.len() - 1] == b'.')
}

/// Whether `host` is an IP address, with or without the brackets of an IPv6 URL host.
fn is_ip(host: &str) -> bool {
    let bare = host
        .strip_prefix('[')
        .and_then(|host| host.strip_suffix(']'))
        .unwrap_or(host);
    bare.parse::<std::net::IpAddr>().is_ok()
}

/// Whether a request path is one a cookie of `path` goes to: the same, or one below it.
fn path_matches(request: &str, path: &str) -> bool {
    if request == path {
        return true;
    }
    if !request.starts_with(path) {
        return false;
    }
    path.ends_with('/') || request.as_bytes().get(path.len()) == Some(&b'/')
}

/// The characters a cookie name may be made of (RFC 6265's `token`).
fn is_token_char(c: char) -> bool {
    c.is_ascii_alphanumeric()
        || matches!(
            c,
            '!' | '#'
                | '$'
                | '%'
                | '&'
                | '\''
                | '*'
                | '+'
                | '-'
                | '.'
                | '^'
                | '_'
                | '`'
                | '|'
                | '~'
        )
}

/// The value without the quotes a server may have put around it.
fn unquote(value: &str) -> &str {
    value
        .strip_prefix('"')
        .and_then(|value| value.strip_suffix('"'))
        .unwrap_or(value)
}

/// Reads an `Expires` date: the three forms HTTP allows — `Sun, 06 Nov 1994 08:49:37 GMT`,
/// `Sunday, 06-Nov-94 08:49:37 GMT` and `Sun Nov  6 08:49:37 1994`.
fn parse_http_date(text: &str) -> Option<SystemTime> {
    let mut day = None;
    let mut month = None;
    let mut year = None;
    let mut time = None;
    for token in text
        .split(|c: char| c == ',' || c == '-' || c.is_whitespace())
        .filter(|token| !token.is_empty())
    {
        if time.is_none() && token.contains(':') {
            let _ = time.replace(token);
            continue;
        }
        if month.is_none() {
            if let Some(index) = month_of(token) {
                let _ = month.replace(index);
                continue;
            }
        }
        if !token.bytes().all(|byte| byte.is_ascii_digit()) {
            continue;
        }
        match token.len() {
            // Four digits and more: the year.
            4.. => {
                let _ = year.replace(token.parse::<i64>().ok()?);
            }
            // One or two: the day first, the year of the two-digit form after it.
            _ if day.is_none() => {
                let _ = day.replace(token.parse::<u32>().ok()?);
            }
            _ if year.is_none() => {
                let short = token.parse::<i64>().ok()?;
                let _ = year.replace(if short >= 70 {
                    1900 + short
                } else {
                    2000 + short
                });
            }
            _ => {}
        }
    }
    let (hour, minute, second) = parse_time(time?)?;
    let month = month?;
    let day = day?;
    let year = year?;
    // RFC 6265 5.1.1: a cookie date whose year is outside 1601..=9999 does not parse. The
    // bound also keeps `days_from_civil` far from an overflow, whatever a server sends.
    if !(1601..=9999).contains(&year) || !(1..=31).contains(&day) || !(1..=12).contains(&month) {
        return None;
    }
    let seconds = days_from_civil(year, month, day)
        .checked_mul(86_400)?
        .checked_add(i64::from(hour * 3600 + minute * 60 + second))?;
    if seconds >= 0 {
        UNIX_EPOCH.checked_add(Duration::from_secs(seconds as u64))
    } else {
        UNIX_EPOCH.checked_sub(Duration::from_secs(seconds.unsigned_abs()))
    }
}

/// The number of a month name (`Nov`), whatever the case.
fn month_of(token: &str) -> Option<u32> {
    const MONTHS: [&str; 12] = [
        "jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec",
    ];
    if token.len() < 3 {
        return None;
    }
    let head = token[..3].to_ascii_lowercase();
    MONTHS
        .iter()
        .position(|month| *month == head)
        .map(|index| index as u32 + 1)
}

/// `hh:mm:ss` of a date.
fn parse_time(token: &str) -> Option<(u32, u32, u32)> {
    let mut parts = token.split(':');
    let hour = parts.next()?.parse::<u32>().ok()?;
    let minute = parts.next()?.parse::<u32>().ok()?;
    let second = parts.next()?.parse::<u32>().ok()?;
    if parts.next().is_some() || hour > 23 || minute > 59 || second > 60 {
        return None;
    }
    // A leap second is sent as 60 and is stored as the second it is.
    Some((hour, minute, second.min(59)))
}

/// The days from 1970-01-01 to `year-month-day` (proleptic Gregorian, from Howard Hinnant's
/// `days_from_civil`).
fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = if year >= 0 { year } else { year - 399 } / 400;
    let year_of_era = year - era * 400;
    let month_index = i64::from(if month > 2 { month - 3 } else { month + 9 });
    let day_of_year = (153 * month_index + 2) / 5 + i64::from(day) - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    era * 146_097 + day_of_era - 719_468
}

#[cfg(test)]
mod tests {
    use super::*;

    fn url(text: &str) -> Url {
        Url::parse(text).expect("a URL")
    }

    fn cookie_of(url_text: &str, header: &str) -> Cookie {
        parse_set_cookie(&url(url_text), header).expect("a cookie")
    }

    fn header(url_text: &str, header: &str) -> Option<String> {
        let mut jar = CookieJar::default();
        jar.store(&url("https://api.example.test/login"), header);
        jar.header_for(&url(url_text), SystemTime::now())
    }

    #[test]
    fn a_set_cookie_is_stored_and_sent_back_to_its_host() {
        let cookie = cookie_of("https://api.example.test/login", "auth=secret; Path=/");
        assert_eq!(cookie.name(), "auth");
        assert_eq!(cookie.value(), "secret");
        assert_eq!(cookie.domain(), "api.example.test");
        assert_eq!(cookie.path(), "/");
        assert!(!cookie.covers_subdomains());
        assert!(!cookie.is_secure());
        assert_eq!(cookie.expires(), None);

        assert_eq!(
            header("https://api.example.test/users/me", "auth=secret"),
            Some("auth=secret".to_string())
        );
        // Another host, and a subdomain of the host that sent it: host-only means neither.
        assert_eq!(header("https://other.example.test/x", "auth=secret"), None);
        assert_eq!(
            header("https://cdn.api.example.test/x", "auth=secret"),
            None
        );
        // The port is not part of a cookie's host.
        assert_eq!(
            header("https://api.example.test:8443/x", "auth=secret"),
            Some("auth=secret".to_string())
        );
    }

    #[test]
    fn a_cookie_with_a_domain_is_sent_to_the_subdomains_too() {
        let cookie = cookie_of(
            "https://api.example.test/login",
            "auth=secret; Domain=.example.test",
        );
        assert_eq!(cookie.domain(), "example.test");
        assert!(cookie.covers_subdomains());

        assert_eq!(
            header(
                "https://cdn.example.test/x",
                "auth=secret; Domain=example.test"
            ),
            Some("auth=secret".to_string())
        );
        assert_eq!(
            header("https://example.test/x", "auth=secret; Domain=example.test"),
            Some("auth=secret".to_string())
        );
        // Not a subdomain: `notexample.test` only ends with the same letters.
        assert_eq!(
            header(
                "https://notexample.test/x",
                "auth=secret; Domain=example.test"
            ),
            None
        );
        // A domain the host that sent the cookie is not part of is ignored.
        assert!(parse_set_cookie(
            &url("https://api.example.test/login"),
            "auth=secret; Domain=other.test"
        )
        .is_none());
        assert!(parse_set_cookie(
            &url("https://example.test.evil.test/login"),
            "auth=secret; Domain=example.test"
        )
        .is_none());
    }

    #[test]
    fn a_secure_cookie_does_not_go_over_http() {
        let cookie = cookie_of("https://api.example.test/login", "auth=secret; Secure");
        assert!(cookie.is_secure());
        assert!(cookie.matches(&url("https://api.example.test/x")));
        assert!(!cookie.matches(&url("http://api.example.test/x")));
        assert_eq!(
            header("http://api.example.test/x", "auth=secret; Secure"),
            None
        );
    }

    #[test]
    fn a_path_scopes_the_cookie() {
        let cookie = cookie_of("https://api.example.test/a/b/login", "auth=secret");
        assert_eq!(cookie.path(), "/a/b");
        assert!(cookie.matches(&url("https://api.example.test/a/b")));
        assert!(cookie.matches(&url("https://api.example.test/a/b/c")));
        assert!(!cookie.matches(&url("https://api.example.test/a/bc")));
        assert!(!cookie.matches(&url("https://api.example.test/x")));
        // A path the server names is used as it is; one that does not start with `/` is not.
        assert_eq!(
            cookie_of("https://api.example.test/x", "auth=secret; Path=/1").path(),
            "/1"
        );
        assert_eq!(
            cookie_of("https://api.example.test/x", "auth=secret; Path=nope").path(),
            "/"
        );
    }

    #[test]
    fn an_expired_cookie_is_not_sent() {
        let mut jar = CookieJar::default();
        let url = url("https://api.example.test/x");
        jar.store(&url, "old=1; Expires=Sun, 06 Nov 1994 08:49:37 GMT");
        assert_eq!(jar.header_for(&url, SystemTime::now()), None);
        assert!(jar.snapshot(SystemTime::now()).is_empty());

        // A cookie that is still ahead of now is sent.
        jar.store(&url, "new=2; Max-Age=3600");
        assert_eq!(
            jar.header_for(&url, SystemTime::now()),
            Some("new=2".to_string())
        );

        // `Max-Age=0` removes the cookie it names, and stores nothing.
        jar.store(&url, "new=2; Max-Age=0");
        assert_eq!(jar.header_for(&url, SystemTime::now()), None);
        assert!(jar.is_empty());
    }

    #[test]
    fn expires_dates_in_the_three_http_forms_are_read() {
        let rfc1123 = parse_http_date("Sun, 06 Nov 1994 08:49:37 GMT").expect("a date");
        assert_eq!(rfc1123, UNIX_EPOCH + Duration::from_secs(784_111_777));
        assert_eq!(
            parse_http_date("Sunday, 06-Nov-94 08:49:37 GMT"),
            Some(rfc1123)
        );
        assert_eq!(parse_http_date("Sun Nov  6 08:49:37 1994"), Some(rfc1123));
        // Before the epoch, and nonsense.
        assert!(parse_http_date("Thu, 01 Jan 1970 00:00:00 GMT").is_some());
        assert!(parse_http_date("Sat, 01 Jan 1966 00:00:00 GMT").is_some());
        assert_eq!(parse_http_date("tomorrow"), None);
        assert_eq!(parse_http_date("Sun, 99 Nov 1994 08:49:37 GMT"), None);
        // RFC 6265's range, and the overflow a huge year used to reach.
        assert_eq!(parse_http_date("Sun, 06 Nov 1600 08:49:37 GMT"), None);
        assert_eq!(parse_http_date("Sun, 06 Nov 10000 08:49:37 GMT"), None);
        assert_eq!(
            parse_http_date("Sun, 06 Nov 999999999999999 08:49:37 GMT"),
            None
        );
        assert_eq!(
            parse_http_date("Sun, 06 Nov 9223372036854775807 08:49:37 GMT"),
            None
        );
    }

    #[test]
    fn an_ip_host_only_matches_itself() {
        // RFC 6265's domain-match: an IP address is never a suffix of another host.
        assert!(
            parse_set_cookie(&url("http://127.0.0.1/login"), "auth=secret; Domain=0.0.1").is_none()
        );
        assert!(parse_set_cookie(
            &url("http://127.0.0.1/login"),
            "auth=secret; Domain=127.0.0.1"
        )
        .is_some());
        assert!(!domain_matches("10.0.0.1", "0.0.1"));
        assert!(domain_matches("127.0.0.1", "127.0.0.1"));
    }

    #[test]
    fn a_header_that_names_no_cookie_is_skipped() {
        assert!(parse_set_cookie(&url("https://a.test/"), "").is_none());
        assert!(parse_set_cookie(&url("https://a.test/"), "no-equals-sign").is_none());
        assert!(parse_set_cookie(&url("https://a.test/"), "=value").is_none());
        assert!(parse_set_cookie(&url("https://a.test/"), "a b=value").is_none());
        // A quoted value is unquoted.
        assert_eq!(
            parse_set_cookie(&url("https://a.test/"), "auth=\"x y\"")
                .expect("a cookie")
                .value(),
            "x y"
        );
    }

    #[test]
    fn the_prefixed_cookies_have_to_keep_their_promises() {
        assert!(parse_set_cookie(&url("https://a.test/"), "__Secure-a=1; Secure").is_some());
        assert!(parse_set_cookie(&url("https://a.test/"), "__Secure-a=1").is_none());
        assert!(parse_set_cookie(&url("https://a.test/"), "__Host-a=1; Secure; Path=/").is_some());
        assert!(parse_set_cookie(
            &url("https://a.test/"),
            "__Host-a=1; Secure; Path=/; Domain=a.test"
        )
        .is_none());
        assert!(
            parse_set_cookie(&url("https://a.test/"), "__Host-a=1; Secure").is_none(),
            "a `__Host-` cookie has to name `/` as its path"
        );
        assert!(parse_set_cookie(&url("https://a.test/"), "__Host-a=1; Path=/").is_none());
    }

    #[test]
    fn the_longest_path_goes_first_and_the_older_cookie_is_replaced() {
        let mut jar = CookieJar::default();
        let page = url("https://api.example.test/a/b");
        jar.store(&page, "auth=1; Path=/");
        jar.store(&page, "auth=2; Path=/a");
        assert_eq!(
            jar.header_for(&page, SystemTime::now()),
            Some("auth=2; auth=1".to_string())
        );
        // The same name, domain and path replaces the cookie it names.
        jar.store(&page, "auth=3; Path=/");
        assert_eq!(
            jar.header_for(&page, SystemTime::now()),
            Some("auth=2; auth=3".to_string())
        );
        assert_eq!(jar.snapshot(SystemTime::now()).len(), 2);
        jar.clear();
        assert!(jar.is_empty());
    }
}
