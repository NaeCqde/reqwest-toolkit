//! The client: its settings, its request builder, and the loop that retries.

use crate::clock::{Clock, SystemClock};
use crate::cookie::{Cookie, CookieJar};
use crate::error::{ApiError, Error};

#[cfg(feature = "stream")]
use crate::byte_stream::{widen, ByteStream};
use crate::retry::{describe_wait, RetryPolicy};
use crate::rules::{Pattern, Rules};
use http::{HeaderMap, Method};
use serde::Serialize;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};
use tokio::sync::Mutex as AsyncMutex;

tokio::task_local! {
    /// Set while an [`UnauthorizedHook`] runs in this task: a request the hook itself makes
    /// must not go through the hook again (that 401 is the hook's own answer).
    static IN_HOOK: ();
}

/// Whether this task is the one running an [`UnauthorizedHook`] right now.
fn in_hook() -> bool {
    IN_HOOK.try_with(|()| ()).is_ok()
}

/// How long connecting and the TLS handshake get, unless [`ClientBuilder::connect_timeout`]
/// says otherwise.
pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(30);

/// How long reading from (or writing to) a connection may stall, unless
/// [`ClientBuilder::read_timeout`] says otherwise. It is not a whole-request limit, so a
/// large upload or download is not cut off as long as it keeps moving.
pub const DEFAULT_READ_TIMEOUT: Duration = Duration::from_secs(60);

/// `user_agent` of a client that was not given one: `reqwest-toolkit/<version>`.
#[must_use]
pub fn default_user_agent() -> String {
    format!("reqwest-toolkit/{}", env!("CARGO_PKG_VERSION"))
}

/// A hook that is called when a request was answered 401 (the session ended), to log in
/// again before the request is sent once more.
///
/// It returns a boxed future, so it can wait on IO of its own (a login request) while the
/// client holds it as a `dyn` value.
pub type UnauthorizedHook = dyn for<'a> Fn(&'a Client) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>>
    + Send
    + Sync
    + 'static;

/// What the client does when the API answers 401.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Unauthorized {
    /// Run the hook (if one is set and its patterns match) and send the request once more.
    /// When no hook applies, the 401 is [`Error::Unauthorized`] and the caller decides.
    #[default]
    Hook,
    /// Never run the hook: every 401 is [`Error::Unauthorized`] and the caller logs in and
    /// sends the request again where it holds the credentials to do so.
    Caller,
}

/// What a client does when an answer is a redirect (3xx).
///
/// The default is [`Redirect::None`], which is what a client of one API wants: the cookie and
/// the builder headers then never leave the base URL's origin at all, and a 3xx is an
/// [`Error::Api`] like any other status.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Redirect {
    /// Follow no redirect; a 3xx is [`Error::Api`].
    #[default]
    None,
    /// Follow the chain, up to `limit` hops, and answer with the last one: [`Response::url`]
    /// is the URL that finally answered. A chain longer than `limit` is
    /// [`Error::Transport`].
    ///
    /// Every hop is built afresh, so the rule of the client still holds: the session cookie
    /// ([`ClientBuilder::cookie`]) is only sent to the origin of the base URL, and a builder
    /// header only where its patterns say ([`ClientBuilder::header_for`]) — or, for the one
    /// from [`ClientBuilder::header`], only to the base origin. The headers of the one
    /// request ([`Request::header`]) stay on their own origin too. A redirect that crosses
    /// hosts therefore leaves them behind. The cookies of the jar are the exception on
    /// purpose: a hop to another host gets the ones that match that host, as a browser does.
    Follow {
        /// How many redirects one request follows before the chain is given up.
        limit: usize,
    },
}

/// A hook and the URLs it is for.
struct Hook {
    /// The patterns the caller passed to `on_unauthorized_for`, trimmed: each is matched
    /// against the whole URL the request goes to (see [`glob`]). `"*"` is every URL.
    patterns: Vec<String>,
    run: Arc<UnauthorizedHook>,
}

impl Hook {
    /// Whether this hook is for `url`, the URL the request was sent to.
    fn applies_to(&self, url: &str) -> bool {
        self.patterns.iter().any(|pattern| glob(pattern, url))
    }
}

/// Whether `pattern` matches `url`: `*` stands for any run of characters (none at all too, `/`
/// and `?` included) and everything else matches itself, so `https://api.example.test/*` covers
/// one API and leaves every other host alone, and `*` covers everything. The whole URL is
/// matched — scheme, host, path and query — and it is compared as it is sent, character for
/// character (a host is written in the same case in both).
fn glob(pattern: &str, url: &str) -> bool {
    let pattern: Vec<char> = pattern.chars().collect();
    let url: Vec<char> = url.chars().collect();
    let (mut p, mut u) = (0, 0);
    // The last star, and the URL position it matched up to: on a dead end, back up to it and
    // let it swallow one more character.
    let mut star = None;
    let mut from = 0;
    while u < url.len() {
        if p < pattern.len() && pattern[p] == '*' {
            star = Some(p);
            from = u;
            p += 1;
        } else if p < pattern.len() && pattern[p] == url[u] {
            p += 1;
            u += 1;
        } else if let Some(at) = star {
            p = at + 1;
            from += 1;
            u = from;
        } else {
            return false;
        }
    }
    // A star at the end of the pattern is happy with nothing.
    while p < pattern.len() && pattern[p] == '*' {
        p += 1;
    }
    p == pattern.len()
}

/// Reads the patterns of a hook, trimmed, refusing one that names nothing.
fn read_patterns<I, S>(entries: I) -> Result<Vec<String>, Error>
where
    I: IntoIterator<Item = S>,
    S: Into<String>,
{
    let mut patterns = Vec::new();
    for entry in entries {
        let entry = entry.into();
        let trimmed = entry.trim();
        if trimmed.is_empty() {
            return Err(Error::Pattern(entry));
        }
        patterns.push(trimmed.to_string());
    }
    Ok(patterns)
}

/// One header the client carries, and the URLs it is for.
#[derive(Debug, Clone)]
struct HeaderScope {
    /// The patterns it goes to. Empty means the origin of the base URL only, which is what
    /// [`ClientBuilder::header`] sets; `"*"` is every URL.
    patterns: Vec<Pattern>,
    name: String,
    value: String,
}

impl HeaderScope {
    /// Whether this header goes to `url` (already parsed, since the request needs it too).
    fn applies_to(&self, url: &reqwest::Url, base_url: &str) -> bool {
        if self.patterns.is_empty() {
            return same_origin(url.as_str(), base_url);
        }
        self.patterns.iter().any(|pattern| pattern.matches(url))
    }
}

/// Reads the patterns a header is scoped by: trimmed, each one a URL pattern, `"*"` for every
/// URL. A pattern that names nothing, and a list that holds none at all, is an error.
fn read_scopes<I, S>(patterns: I) -> Result<Vec<Pattern>, Error>
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    let mut scopes = Vec::new();
    for entry in patterns {
        let entry = entry.as_ref();
        let trimmed = entry.trim();
        if trimmed.is_empty() {
            return Err(Error::Pattern(entry.to_owned()));
        }
        scopes.push(Pattern::parse(trimmed).map_err(Error::PatternInvalid)?);
    }
    if scopes.is_empty() {
        return Err(Error::Pattern(String::new()));
    }
    Ok(scopes)
}

/// Where the client tells what it waits for.
pub type Notifier = dyn Fn(&str) + Send + Sync + 'static;

/// A client of one REST API.
///
/// One client is one session: it holds the `Cookie` header, the headers every request
/// carries, the waits of every URL ([`Rules`]) and the clock. Requests are made through the
/// builders of [`Client::get`] and friends, which end in `.send().await`.
///
/// ```
/// use std::time::Duration;
/// use reqwest_toolkit::Client;
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() {
/// let mut client = Client::builder()
///     .user_agent("my-app/1.0")
///     .cookie("auth=...")
///     .build();
/// client.rules_mut().fallback_mut().retry.rate_limit_wait = Duration::from_secs(60);
/// // client.get("/users/me").send().await?;
/// # }
/// ```
pub struct Client {
    base_url: String,
    user_agent: String,
    http: reqwest::Client,
    cookie: Mutex<Option<String>>,
    headers: Vec<HeaderScope>,
    cookies: Mutex<CookieJar>,
    rules: Rules,
    last_request: Mutex<Option<Instant>>,
    clock: Arc<dyn Clock>,
    redirect: Redirect,
    unauthorized: Unauthorized,
    hook: Option<Hook>,
    notifier: Arc<Notifier>,
    /// Held by the one request that runs the hook, so a burst of 401s logs in once and the
    /// others wait here instead of logging in again.
    relogin: AsyncMutex<()>,
    /// Bumped after the hook succeeded: a request that waited for the login sees a
    /// different value and sends again instead of logging in itself.
    generation: AtomicU64,
}

impl Client {
    /// A builder with every default in place.
    #[must_use]
    pub fn builder() -> ClientBuilder {
        ClientBuilder::default()
    }

    /// The base URL requests are made against, without a trailing `/`; empty when the
    /// builder was not given one, and then only a full URL can be sent.
    #[must_use]
    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    /// The `User-Agent` every request carries.
    #[must_use]
    pub fn user_agent(&self) -> &str {
        &self.user_agent
    }

    /// The cookie every request to the API carries (`auth=...`), if there is one.
    #[must_use]
    pub fn cookie(&self) -> Option<String> {
        self.cookie
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// Sets the cookie requests carry, typically the `auth` cookie of a login.
    ///
    /// Takes `&self` on purpose: an [`UnauthorizedHook`] gets the client by reference and
    /// puts the cookie of the new session here before the request is sent again.
    pub fn set_cookie(&self, cookie: impl Into<String>) {
        let cookie = cookie.into();
        *self.cookie.lock().unwrap_or_else(|e| e.into_inner()) = if cookie.is_empty() {
            None
        } else {
            Some(cookie)
        };
    }

    /// Drops the cookie, so requests go out as an anonymous visitor.
    pub fn clear_cookie(&self) {
        *self.cookie.lock().unwrap_or_else(|e| e.into_inner()) = None;
    }

    /// Adds (or replaces) a header every request to the base URL's origin carries
    /// (`X-Client-Version`, ...).
    ///
    /// It does not reach another host: for a header that is scoped by URL patterns, set it on
    /// the builder with [`ClientBuilder::header_for`].
    pub fn set_header(&mut self, name: impl Into<String>, value: impl Into<String>) {
        let name = name.into();
        let value = value.into();
        if let Some(existing) = self
            .headers
            .iter_mut()
            .find(|header| header.patterns.is_empty() && header.name == name)
        {
            existing.value = value;
        } else {
            self.headers.push(HeaderScope {
                patterns: Vec::new(),
                name,
                value,
            });
        }
    }

    /// The cookies of the client's jar: what the API sent back with `Set-Cookie` and that has
    /// not expired (a session cookie the caller set with [`cookie`](Self::cookie) is not
    /// one of them; it goes to the base origin only, as before).
    ///
    /// The jar is fed by every answer of the client, the redirects it follows included, and
    /// the cookies it holds are sent back to the URL each one matches
    /// ([`Cookie::matches`]). Nothing of it touches a disk.
    #[must_use]
    pub fn cookies(&self) -> Vec<Cookie> {
        self.cookies
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .snapshot(SystemTime::now())
    }

    /// Drops every cookie of the jar (the session cookie of [`cookie`](Self::cookie) is not
    /// one of them; [`clear_cookie`](Self::clear_cookie) drops that).
    pub fn clear_cookies(&self) {
        self.cookies
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
    }

    /// The waits of every URL: the interval between requests and the retry policy, per pattern.
    #[must_use]
    pub fn rules(&self) -> &Rules {
        &self.rules
    }

    /// Changes the waits; the next request uses the new rules.
    pub fn set_rules(&mut self, rules: Rules) {
        self.rules = rules;
    }

    /// The rules, to change one in place (the next request uses the change).
    pub fn rules_mut(&mut self) -> &mut Rules {
        &mut self.rules
    }

    /// The clock waits go through (the real one unless a test replaced it).
    #[must_use]
    pub fn clock(&self) -> &dyn Clock {
        self.clock.as_ref()
    }

    /// Sets what happens when a request was answered 401: log in again here, and the
    /// request is sent once more with the cookie that was put on this client.
    ///
    /// It is called at most once per request, and never for a 401 to a request that is
    /// itself made from inside the hook (that 401 is the hook's own answer). Without a hook,
    /// with [`Unauthorized::Caller`], when the hook's patterns do not cover the URL, when the
    /// request carried no cookie, or for the hook's own 401, a 401 is
    /// [`Error::Unauthorized`] and the caller decides.
    ///
    /// Requests that are answered 401 at the same time share one call: the first one runs
    /// the hook, the others wait for it and then send again, so a burst of failures logs in
    /// once instead of once per request. The hook is run in the task of the request that
    /// wins, so a request it makes itself (its login) is awaited on that same task; a task
    /// the hook spawns does not inherit that mark, and a request it makes waits for the
    /// running login instead of starting another one.
    ///
    /// A hook that fails returns its [`Error`] to the caller of the request that ran it, and
    /// the request is not sent again; a request that was waiting then runs the hook itself.
    pub fn on_unauthorized<F>(&mut self, hook: F)
    where
        F: for<'a> Fn(&'a Client) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>>
            + Send
            + Sync
            + 'static,
    {
        self.on_unauthorized_for(["*"], hook)
            .expect("\"*\" names every URL");
    }

    /// Like [`on_unauthorized`](Self::on_unauthorized), but only for the requests whose URL
    /// matches one of `patterns`: `*` stands for any run of characters, and everything else
    /// matches itself.
    ///
    /// The whole URL is matched, so the host and the path can both be named:
    /// `"https://api.example.test/*"` covers that API and leaves every other host alone,
    /// and `"https://api.example.test/1/*"` one part of it. `"*"` is every URL, which is
    /// what [`on_unauthorized`](Self::on_unauthorized) sets. A pattern that names nothing
    /// (empty, or only spaces) is an error: the hook would never run.
    ///
    /// A pattern is text, not a host check: `*` also matches `.`, `/` and `?`, so
    /// `"*vrchat.cloud*"` also matches `https://vrchat.cloud.evil.test/` and
    /// `https://evil.test/?next=vrchat.cloud`. A `*` in the authority is no safer:
    /// `"https://*.vrchat.cloud/*"` also matches `https://evil.test/.vrchat.cloud/1`,
    /// because the `*` can run over the `/` and into the path. A hook that must only run for
    /// one domain therefore needs a literal scheme and host (`"https://api.vrchat.cloud/*"`),
    /// one pattern per host, with no `*` in the authority.
    ///
    /// A star right after the host is the same trap: `"https://api.example.test*"` also
    /// matches `https://api.example.testmalware.lol/`. It is not needed to cover the bare
    /// host either, since a request URL always has the `/` of an empty path — `"<scheme>://<host>/*"`
    /// is the pattern to write.
    ///
    /// A 401 the patterns do not cover — or when no hook was set at all — is
    /// [`Error::Unauthorized`] and the hook is not run, so a hook that logs in to one API is
    /// not run because another API answered 401.
    ///
    /// # Errors
    ///
    /// [`Error::Pattern`] when a pattern is empty or only spaces.
    pub fn on_unauthorized_for<I, S, F>(&mut self, patterns: I, hook: F) -> Result<(), Error>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
        F: for<'a> Fn(&'a Client) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>>
            + Send
            + Sync
            + 'static,
    {
        self.hook = Some(Hook {
            patterns: read_patterns(patterns)?,
            run: Arc::new(hook),
        });
        Ok(())
    }

    /// Sets where waits are reported (never waits that are not taken).
    pub fn set_notifier<F>(&mut self, notifier: F)
    where
        F: Fn(&str) + Send + Sync + 'static,
    {
        self.notifier = Arc::new(notifier);
    }

    /// The absolute URL of an API path: `/users/me` against the base URL; a full URL is
    /// used as it is.
    ///
    /// # Errors
    ///
    /// A path that does not start with `/` (or with `http://` / `https://`) is an
    /// [`Error::Url`].
    pub fn url(&self, path: &str) -> Result<String, Error> {
        if path.starts_with("https://") || path.starts_with("http://") {
            Ok(path.to_string())
        } else if self.base_url.is_empty() {
            Err(Error::Url(
                "the client has no base URL: give one with ClientBuilder::base_url".to_owned(),
            ))
        } else if path.starts_with('/') {
            Ok(format!("{}{}", self.base_url, path))
        } else {
            Err(Error::Url(format!(
                "an API path has to start with / (like /users/me): {path}"
            )))
        }
    }

    /// Sends a GET to `path` (`/users/me`).
    pub fn get(&self, path: impl Into<String>) -> Request<'_> {
        Request::new(self, Method::GET, path.into())
    }

    /// Sends a POST to `path`, with a body from [`Request::json`], [`Request::form`] or
    /// [`Request::body`].
    pub fn post(&self, path: impl Into<String>) -> Request<'_> {
        Request::new(self, Method::POST, path.into())
    }

    /// Sends a PUT to `path`, with a body from [`Request::json`], [`Request::form`] or
    /// [`Request::body`].
    pub fn put(&self, path: impl Into<String>) -> Request<'_> {
        Request::new(self, Method::PUT, path.into())
    }

    /// Sends a PATCH to `path`, with a body from [`Request::json`], [`Request::form`] or
    /// [`Request::body`].
    pub fn patch(&self, path: impl Into<String>) -> Request<'_> {
        Request::new(self, Method::PATCH, path.into())
    }

    /// Sends a DELETE to `path`.
    pub fn delete(&self, path: impl Into<String>) -> Request<'_> {
        Request::new(self, Method::DELETE, path.into())
    }

    /// The `Cookie` header of a request to `url`: the session cookie the caller set, when
    /// `url` is on the origin of the base URL, and the jar's cookies that match `url`.
    fn cookie_header(&self, url: &reqwest::Url) -> Option<String> {
        let mut parts = Vec::new();
        if same_origin(url.as_str(), &self.base_url) {
            if let Some(cookie) = self.cookie().filter(|cookie| !cookie.is_empty()) {
                parts.push(cookie);
            }
        }
        if let Some(jar) = self
            .cookies
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .header_for(url, SystemTime::now())
        {
            parts.push(jar);
        }
        (!parts.is_empty()).then(|| parts.join("; "))
    }

    /// Stores the cookies an answer from `url` set, so the next request to a URL they match
    /// sends them again.
    fn store_cookies(&self, url: &str, headers: &HeaderMap) {
        let Ok(url) = reqwest::Url::parse(url) else {
            return;
        };
        let mut candidates = Vec::new();
        for value in headers.get_all(http::header::SET_COOKIE).iter() {
            if let Ok(text) = value.to_str() {
                candidates.push(text.to_owned());
            }
        }
        if candidates.is_empty() {
            return;
        }
        let mut jar = self.cookies.lock().unwrap_or_else(|e| e.into_inner());
        for header in candidates {
            jar.store(&url, &header);
        }
    }

    /// Waits out the interval of this client, then records the request: called right
    /// before every attempt goes out. A URL the rules leave out is neither waited for nor
    /// recorded, so it does not delay the requests that are waited for.
    async fn wait_for_interval(&self, url: &str) {
        let Some(waits) = self.rules.waits_for(url) else {
            return;
        };
        let min = waits.interval.min_interval;
        let wait = {
            let last = *self.last_request.lock().unwrap_or_else(|e| e.into_inner());
            match last {
                Some(last) => {
                    let elapsed = self.clock.now().saturating_duration_since(last);
                    (elapsed < min).then(|| min - elapsed)
                }
                None => None,
            }
        };
        if let Some(wait) = wait {
            self.clock.sleep(wait).await;
        }
        *self.last_request.lock().unwrap_or_else(|e| e.into_inner()) = Some(self.clock.now());
    }

    /// Tells one wait (through the notifier the client was given).
    fn notice(&self, message: &str) {
        (self.notifier)(message);
    }

    /// The URL this answer sends the request to next, when this client follows redirects:
    /// the location (resolved against `from`), the method to send there, and whether the body
    /// goes again. A `303` — and a `301`/`302` that answered a `POST` — becomes a `GET`
    /// without a body, as a browser does it; `307`/`308` keep both.
    fn redirect_to(
        &self,
        status: u16,
        headers: &HeaderMap,
        from: &str,
        method: &Method,
    ) -> Option<(String, Method, bool)> {
        if self.redirect == Redirect::None {
            return None;
        }
        let location = headers.get(http::header::LOCATION)?.to_str().ok()?;
        let next = reqwest::Url::parse(from).ok()?.join(location).ok()?;
        // Only a location that is still HTTP is ours; anything else is no answer to follow.
        if next.scheme() != "http" && next.scheme() != "https" {
            return None;
        }
        let same_body = matches!(status, 307 | 308);
        let method = if same_body || *method == Method::HEAD {
            method.clone()
        } else {
            Method::GET
        };
        Some((next.to_string(), method, same_body))
    }

    /// Sends the request, waiting and sending it again as the rules for its URL say.
    ///
    /// A body that cannot be made again (a stream, feature `stream`) makes the request
    /// one-shot: it is sent once, and the interval of the URL is the only wait it takes.
    async fn execute(
        &self,
        method: Method,
        url: &str,
        headers: &[(String, String)],
        payload: Option<Payload>,
        timeout: Option<Duration>,
        once: bool,
    ) -> Result<Response, Error> {
        // A URL no rule names is sent without waiting: the interval, the backoff and the 429
        // wait are all in the policy, so a policy with no durations is the whole of it.
        let policy = match self.rules.waits_for(url) {
            Some(waits) => waits.retry.clone(),
            None => RetryPolicy::new().without_waits(),
        };
        // A streamed body leaves memory as it is sent, so there is no second copy to send:
        // such a request is one attempt whatever the policy says. The 5xx and the transport
        // branches follow `max_attempts`, the 429 and the 401 branches check `one_shot`.
        let one_shot = once || payload.as_ref().is_some_and(Payload::is_one_shot);
        let max_attempts = if one_shot {
            1
        } else {
            policy.max_attempts.max(1)
        };
        let mut payload = payload;
        // Attempts spent on 5xx and communication errors, and waits spent on 429, are counted apart.
        let mut retries = 0u32;
        let mut waited_429 = 0u32;
        let mut relogged = false;
        loop {
            self.wait_for_interval(url).await;
            // Read before the attempt goes out: if another request logs in while this one is
            // on the wire, the value it sees next time has moved and it does not log in again.
            // The generation is read before the cookie, so a login that finishes in between
            // is seen with its cookie rather than a stale one (that stale pair would log in a
            // second time, once per racing request).
            let seen = self.generation.load(Ordering::SeqCst);
            let cookie = self.cookie().unwrap_or_default();
            match self
                .send_once(&method, url, headers, payload.as_mut(), timeout)
                .await
            {
                Ok((status, headers, body, url)) if (200..300).contains(&status) => {
                    return Ok(Response {
                        status,
                        url,
                        headers,
                        body,
                    });
                }
                Ok((status, headers, body, _)) => {
                    // A 429 is waited out: what Retry-After says (with a margin), otherwise the
                    // configured wait. Zero waits means a 429 is an error at once.
                    if status == 429
                        && !one_shot
                        && !policy.rate_limit_wait.is_zero()
                        && waited_429 < policy.rate_limit_tries
                    {
                        waited_429 += 1;
                        let said = policy.retry_after(&headers);
                        let wait = said.unwrap_or(policy.rate_limit_wait);
                        self.notice(&format!(
                            "the server answered 429 (too many requests) to {url}: waiting {} before trying again ({}/{}){}",
                            describe_wait(wait),
                            waited_429,
                            policy.rate_limit_tries,
                            if said.is_some() {
                                " as the answer says (Retry-After)"
                            } else {
                                ""
                            }
                        ));
                        self.clock.sleep(wait).await;
                        continue;
                    }
                    // The session ended: log in again (through the hook) and send once more.
                    // One request runs the hook; the requests answered 401 at the same time
                    // wait here and send again with the cookie the hook put on the client,
                    // without logging in a second time. A 401 to a request the hook itself
                    // makes is the hook's own answer, and a request that carried no cookie
                    // cannot have had a session to renew.
                    if status == 401 {
                        let renew = !one_shot
                            && self.unauthorized == Unauthorized::Hook
                            && !relogged
                            && !cookie.is_empty()
                            && !in_hook()
                            && self.hook.as_ref().is_some_and(|hook| hook.applies_to(url));
                        if renew {
                            let hook = self
                                .hook
                                .as_ref()
                                .map(|hook| Arc::clone(&hook.run))
                                .expect("a hook that applies");
                            relogged = true;
                            let logged_in = self.relogin.lock().await;
                            if self.generation.load(Ordering::SeqCst) == seen {
                                let outcome = IN_HOOK.scope((), hook(self)).await;
                                match outcome {
                                    Ok(()) => {
                                        self.generation.fetch_add(1, Ordering::SeqCst);
                                    }
                                    Err(error) => return Err(error),
                                }
                            }
                            drop(logged_in);
                            continue;
                        }
                        // Not for the client to log in: the caller has what it takes.
                        return Err(Error::Unauthorized(ApiError {
                            status,
                            url: url.to_string(),
                            body,
                        }));
                    }
                    if (500..600).contains(&status) && retries + 1 < max_attempts {
                        retries += 1;
                        let wait = policy.backoff(retries);
                        self.notice(&format!(
                            "the server answered {status} to {url}: waiting {} before trying again ({}/{})",
                            describe_wait(wait),
                            retries + 1,
                            max_attempts
                        ));
                        self.clock.sleep(wait).await;
                        continue;
                    }
                    return Err(Error::Api(ApiError {
                        status,
                        url: url.to_string(),
                        body,
                    }));
                }
                Err(error) => {
                    if retries + 1 < max_attempts {
                        retries += 1;
                        let wait = policy.backoff(retries);
                        self.notice(&format!(
                            "the request to {url} failed ({}): waiting {} before trying again ({}/{})",
                            error,
                            describe_wait(wait),
                            retries + 1,
                            max_attempts
                        ));
                        self.clock.sleep(wait).await;
                        continue;
                    }
                    return Err(error);
                }
            }
        }
    }

    /// Sends and hands the body back unread (feature `stream`).
    ///
    /// Everything up to the head of the answer follows the same rules as [`Client::execute`]:
    /// the interval, the 401 hook, a 429 waited out, a 5xx or a communication error backed off
    /// and tried again. Once a 2xx has arrived the body is the caller's: it is never read for
    /// them, so it is not retried either — a body that breaks off is `Error::Transport`.
    ///
    /// A request whose own body is a stream (feature `stream`) is sent once here too: the
    /// body cannot be made again (see [`Client::execute`]).
    ///
    /// # Errors
    ///
    /// [`Error::Unauthorized`] when the answer is a 401 the hook does not handle, [`Error::Api`]
    /// for any other status that is not a 2xx.
    #[cfg(feature = "stream")]
    async fn execute_stream(
        &self,
        method: Method,
        url: &str,
        headers: &[(String, String)],
        payload: Option<Payload>,
        timeout: Option<Duration>,
    ) -> Result<StreamResponse, Error> {
        let policy = match self.rules.waits_for(url) {
            Some(waits) => waits.retry.clone(),
            None => RetryPolicy::new().without_waits(),
        };
        let one_shot = payload.as_ref().is_some_and(Payload::is_one_shot);
        let max_attempts = if one_shot {
            1
        } else {
            policy.max_attempts.max(1)
        };
        let mut payload = payload;
        let mut retries = 0u32;
        let mut waited_429 = 0u32;
        let mut relogged = false;
        loop {
            self.wait_for_interval(url).await;
            let seen = self.generation.load(Ordering::SeqCst);
            let cookie = self.cookie().unwrap_or_default();
            let response = match self
                .stream_once(&method, url, headers, payload.as_mut(), timeout)
                .await
            {
                Ok(response) => response,
                Err(error) => {
                    if retries + 1 < max_attempts {
                        retries += 1;
                        let wait = policy.backoff(retries);
                        self.notice(&format!(
                            "the request to {url} failed ({}): waiting {} before trying again ({}/{})",
                            error,
                            describe_wait(wait),
                            retries + 1,
                            max_attempts
                        ));
                        self.clock.sleep(wait).await;
                        continue;
                    }
                    return Err(error);
                }
            };
            let status = response.status().as_u16();
            let answer_headers = response.headers().clone();
            if (200..300).contains(&status) {
                return Ok(StreamResponse {
                    status,
                    headers: answer_headers,
                    inner: response,
                });
            }
            // The head says what to do; the body of a 429 or a 5xx is not needed for it.
            if status == 429
                && !one_shot
                && !policy.rate_limit_wait.is_zero()
                && waited_429 < policy.rate_limit_tries
            {
                waited_429 += 1;
                let said = policy.retry_after(&answer_headers);
                let wait = said.unwrap_or(policy.rate_limit_wait);
                self.notice(&format!(
                    "the server answered 429 (too many requests) to {url}: waiting {} before trying again ({}/{}){}",
                    describe_wait(wait),
                    waited_429,
                    policy.rate_limit_tries,
                    if said.is_some() {
                        " as the answer says (Retry-After)"
                    } else {
                        ""
                    }
                ));
                drop(response);
                self.clock.sleep(wait).await;
                continue;
            }
            if status == 401 {
                let renew = !one_shot
                    && self.unauthorized == Unauthorized::Hook
                    && !relogged
                    && !cookie.is_empty()
                    && !in_hook()
                    && self.hook.as_ref().is_some_and(|hook| hook.applies_to(url));
                if renew {
                    let hook = self
                        .hook
                        .as_ref()
                        .map(|hook| Arc::clone(&hook.run))
                        .expect("a hook that applies");
                    relogged = true;
                    let logged_in = self.relogin.lock().await;
                    if self.generation.load(Ordering::SeqCst) == seen {
                        match IN_HOOK.scope((), hook(self)).await {
                            Ok(()) => {
                                self.generation.fetch_add(1, Ordering::SeqCst);
                            }
                            Err(error) => return Err(error),
                        }
                    }
                    drop(logged_in);
                    continue;
                }
            }
            if (500..600).contains(&status) && retries + 1 < max_attempts {
                retries += 1;
                let wait = policy.backoff(retries);
                self.notice(&format!(
                    "the server answered {status} to {url}: waiting {} before trying again ({}/{})",
                    describe_wait(wait),
                    retries + 1,
                    max_attempts
                ));
                drop(response);
                self.clock.sleep(wait).await;
                continue;
            }
            // The body of an answer that is not an answer carries the message.
            let body = response
                .bytes()
                .await
                .map_err(|e| Error::Transport(format!("the answer of {url} broke off: {e}")))?
                .to_vec();
            let api = ApiError {
                status,
                url: url.to_string(),
                body,
            };
            return if status == 401 {
                Err(Error::Unauthorized(api))
            } else {
                Err(Error::Api(api))
            };
        }
    }

    /// One attempt: builds the request afresh (the URL, the headers, the body of this try),
    /// follows the redirects this client follows, and reads the whole answer. The last item is
    /// the URL that answered (the one sent, or the end of the chain).
    async fn send_once(
        &self,
        method: &Method,
        url: &str,
        extra: &[(String, String)],
        payload: Option<&mut Payload>,
        timeout: Option<Duration>,
    ) -> Result<(u16, HeaderMap, Vec<u8>, String), Error> {
        let response = self
            .send_following(method, url, extra, payload, timeout)
            .await?;
        let final_url = response.url().to_string();
        let status = response.status().as_u16();
        let headers = response.headers().clone();
        let body = response
            .bytes()
            .await
            .map_err(|e| Error::Transport(format!("the answer of {url} broke off: {e}")))?
            .to_vec();
        Ok((status, headers, body, final_url))
    }

    /// One attempt whose body is left unread: the caller takes the bytes as they arrive.
    #[cfg(feature = "stream")]
    async fn stream_once(
        &self,
        method: &Method,
        url: &str,
        extra: &[(String, String)],
        payload: Option<&mut Payload>,
        timeout: Option<Duration>,
    ) -> Result<reqwest::Response, Error> {
        self.send_following(method, url, extra, payload, timeout)
            .await
    }

    /// One attempt, hop by hop: a 3xx is followed (up to [`Redirect::Follow`]'s `limit`) and the
    /// answer that is not a redirect is returned.
    ///
    /// The hops are sent by [`Client::build`] like any other request, so the cookie and the
    /// headers still only go where they belong, and every hop's `Set-Cookie` is put in the jar
    /// before the next one is built: a login that answers a redirect stores its cookie too.
    ///
    /// reqwest's own redirect following is not used, because it would carry the request's
    /// headers to whatever host the chain names (it strips `Authorization` and `Cookie` only).
    async fn send_following(
        &self,
        method: &Method,
        url: &str,
        extra: &[(String, String)],
        mut payload: Option<&mut Payload>,
        timeout: Option<Duration>,
    ) -> Result<reqwest::Response, Error> {
        let limit = match self.redirect {
            Redirect::None => 0,
            Redirect::Follow { limit } => limit,
        };
        let mut method = method.clone();
        let mut target = url.to_string();
        let mut hops = 0usize;
        // A redirect that turns the request into a `GET` drops the body of the caller.
        let mut keep_body = true;
        // The headers of one request (`extra`) belong to the URL the caller named, not to a
        // URL a server sends us to: on a hop to another origin they are left behind, like the
        // cookie and the builder headers (which `build` already keeps to the base origin).
        let mut extra_for_hop = extra;
        loop {
            let attempt = if keep_body {
                one_body(payload.as_deref_mut())
            } else {
                one_body(None)
            };
            let response = self
                .build(&method, &target, extra_for_hop, attempt, timeout)?
                .send()
                .await
                .map_err(|e| Error::Transport(format!("the request to {url} failed: {e}")))?;
            // Every answer may set cookies — a redirect on the way to the API as much as the
            // last one — and they are kept before the next hop is built, so a hop that
            // follows a `Set-Cookie` sends it back.
            self.store_cookies(&target, response.headers());
            let status = response.status().as_u16();
            let Some((to, next_method, same_body)) =
                self.redirect_to(status, response.headers(), &target, &method)
            else {
                return Ok(response);
            };
            if hops >= limit {
                return Err(Error::Transport(format!(
                    "the request to {url} was redirected {limit} times: the next one to {to} was not followed"
                )));
            }
            // A body that cannot be made again (a streamed one) is not sent twice: the
            // `307`/`308` answer is the answer.
            if same_body
                && payload
                    .as_ref()
                    .is_some_and(|payload| payload.is_one_shot())
            {
                return Ok(response);
            }
            hops += 1;
            method = next_method;
            keep_body = same_body;
            target = to;
            extra_for_hop = if same_origin(&target, url) {
                extra
            } else {
                &[]
            };
        }
    }

    fn build(
        &self,
        method: &Method,
        url: &str,
        extra: &[(String, String)],
        attempt: Attempt,
        timeout: Option<Duration>,
    ) -> Result<reqwest::RequestBuilder, Error> {
        let target = reqwest::Url::parse(url)
            .map_err(|e| Error::Url(format!("the request for {url} could not be built: {e}")))?;
        let mut headers = HeaderMap::new();
        // What the client is (not who the caller is) goes everywhere, whatever the host.
        header(&mut headers, "User-Agent", self.user_agent.as_str(), url)?;
        header(&mut headers, "Accept", "application/json", url)?;
        // A builder header goes to the URLs its patterns name, and one without a pattern (from
        // `header(..)`) to the origin of the base URL only: it is a credential, and never
        // travels to another host or over a downgraded scheme by itself. `header_for(["*"], ..)`
        // is how a header is meant for every host.
        for scope in &self.headers {
            if scope.applies_to(&target, &self.base_url) {
                header(&mut headers, &scope.name, &scope.value, url)?;
            }
        }
        // The headers of the one request belong to the URL the caller named; `send_following`
        // drops them on a hop to another origin.
        for (name, value) in extra {
            header(&mut headers, name, value, url)?;
        }
        // The session cookie (base origin only) and the cookies the API set, which know their
        // own hosts and paths.
        if let Some(cookie) = self.cookie_header(&target) {
            header(&mut headers, "Cookie", &cookie, url)?;
        }
        if let Some(content_type) = attempt.content_type {
            header(&mut headers, "Content-Type", content_type, url)?;
        }
        let mut builder = self
            .http
            .request(method.clone(), target)
            .headers(headers)
            .body(attempt.body);
        // `ureq` had a connect/send/recv timeout apart; `reqwest` has one limit for the whole
        // request (connect and TLS included), so a per-request override is applied here.
        if let Some(timeout) = timeout {
            builder = builder.timeout(timeout);
        }
        Ok(builder)
    }
}

/// Builds a [`Client`]: see [`Client::builder`].
pub struct ClientBuilder {
    base_url: String,
    user_agent: String,
    cookie: Option<String>,
    headers: Vec<HeaderScope>,
    rules: Rules,
    connect_timeout: Option<Duration>,
    read_timeout: Option<Duration>,
    proxy: Option<String>,
    redirect: Redirect,
    clock: Arc<dyn Clock>,
    notifier: Arc<Notifier>,
    unauthorized: Unauthorized,
    hook: Option<Hook>,
}

impl Default for ClientBuilder {
    fn default() -> Self {
        Self {
            base_url: String::new(),
            user_agent: default_user_agent(),
            cookie: None,
            headers: Vec::new(),
            rules: Rules::nothing(),
            connect_timeout: Some(DEFAULT_CONNECT_TIMEOUT),
            read_timeout: Some(DEFAULT_READ_TIMEOUT),
            proxy: None,
            redirect: Redirect::None,
            clock: Arc::new(SystemClock),
            notifier: Arc::new(|message: &str| eprintln!("{message}")),
            unauthorized: Unauthorized::default(),
            hook: None,
        }
    }
}

impl ClientBuilder {
    /// The API the client goes to. A trailing `/` is dropped. Without one, a client can only
    /// be given full URLs.
    #[must_use]
    pub fn base_url(mut self, base_url: impl Into<String>) -> Self {
        self.base_url = base_url.into().trim_end_matches('/').to_string();
        self
    }

    /// The `User-Agent` every request carries (default: [`default_user_agent`]).
    #[must_use]
    pub fn user_agent(mut self, user_agent: impl Into<String>) -> Self {
        self.user_agent = user_agent.into();
        self
    }

    /// The cookie every request to the API carries (`auth=...`).
    ///
    /// It is a session of the base URL: it goes to the origin of the base URL only, never to
    /// another host, whatever the [`header_for`](Self::header_for) patterns say. Cookies the
    /// API sends back are kept apart from it, in the jar of the client
    /// ([`Client::cookies`]), which knows the host and path of each one.
    #[must_use]
    pub fn cookie(mut self, cookie: impl Into<String>) -> Self {
        self.cookie = Some(cookie.into());
        self
    }

    /// Adds a header every request to the origin of the base URL carries
    /// (`X-Client-Version`, ...).
    ///
    /// It is the unscoped form: another host gets nothing from it. For a header that goes
    /// where URL patterns say — every host, one API, one part of one API — use
    /// [`header_for`](Self::header_for).
    #[must_use]
    pub fn header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.push(HeaderScope {
            patterns: Vec::new(),
            name: name.into(),
            value: value.into(),
        });
        self
    }

    /// Adds a header and the URLs it is for: `patterns` are [`Rules`]-style URL patterns, `"*"`
    /// standing for any run of characters over the whole URL (`"*"` alone is every URL).
    ///
    /// It is how a client of many hosts says what it is: `header_for(["*"], "User-Agent",
    /// "my-scraper/1.0")` sends one `User-Agent` everywhere, and
    /// `header_for(["https://a.example/*"], "X-Key", "...")` sends a key to one API only.
    /// Several patterns are one header's worth: a URL any of them names gets it.
    ///
    /// The cookie of [`cookie`](Self::cookie) is not widened with it: that one is a session of
    /// the base URL and only goes to its origin.
    ///
    /// ```
    /// # fn build() -> Result<(), reqwest_toolkit::Error> {
    /// let client = reqwest_toolkit::Client::builder()
    ///     .base_url("https://api.example.test")
    ///     // every host the client talks to hears the same name
    ///     .header_for(["*"], "User-Agent", "my-scraper/1.0")?
    ///     // … but this key is only for one of them
    ///     .header_for(["https://a.example/*"], "X-Api-Key", "...")?
    ///     .build();
    /// # Ok(()) }
    /// ```
    ///
    /// # Errors
    ///
    /// [`Error::Pattern`] when a pattern is empty or only spaces, or when the list is empty (a
    /// header for no URL at all), and [`Error::PatternInvalid`] when a pattern is not a URL
    /// pattern.
    pub fn header_for<I, S>(
        mut self,
        patterns: I,
        name: impl Into<String>,
        value: impl Into<String>,
    ) -> Result<Self, Error>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let patterns = read_scopes(patterns)?;
        self.headers.push(HeaderScope {
            patterns,
            name: name.into(),
            value: value.into(),
        });
        Ok(self)
    }

    /// The proxy every request of this client goes through (`http://127.0.0.1:8080`, ...).
    ///
    /// It is installed with `reqwest::Proxy::all`, so it covers every request of the client,
    /// whatever the URL and the scheme — the proxies the `system-proxy` feature reads are then
    /// not used any more.
    ///
    /// [`build`](Self::build) does not panic because the URL is unreadable: the client goes
    /// out without a proxy and the notifier says so (see [`notifier`](Self::notifier)).
    #[must_use]
    pub fn proxy(mut self, proxy: impl Into<String>) -> Self {
        self.proxy = Some(proxy.into());
        self
    }

    /// [`proxy`](Self::proxy) for a value that may be missing: `None` sets no proxy.
    #[must_use]
    pub fn proxy_opt(mut self, proxy: Option<String>) -> Self {
        if let Some(proxy) = proxy {
            self.proxy = Some(proxy);
        }
        self
    }

    /// What the client does with a 3xx answer (default [`Redirect::None`]: nothing, the 3xx is
    /// an [`Error::Api`]).
    ///
    /// With [`Redirect::Follow`] the answer is the one at the end of the chain, and
    /// [`Response::url`] says which URL answered. The hops are sent by the client itself, hop
    /// by hop, so the rule of the client still holds on every one of them: the session cookie
    /// and an unscoped builder header are only sent to the origin of the base URL, and a
    /// header scoped by [`header_for`](Self::header_for) only where its patterns say. A chain
    /// that crosses hosts therefore leaves them behind — reqwest's own following is not used,
    /// since it would carry the request's other headers to the next host. The cookies of the
    /// jar follow their own hosts across the chain, as in a browser.
    #[must_use]
    pub fn redirect(mut self, redirect: Redirect) -> Self {
        self.redirect = redirect;
        self
    }

    /// The waits of every URL (default: no rule, so nothing waits).
    ///
    /// A URL a rule matches is sent with that rule's waits; the most specific match wins.
    #[must_use]
    pub fn rules(mut self, rules: Rules) -> Self {
        self.rules = rules;
        self
    }

    /// How long connecting and the TLS handshake get (`None`: no limit).
    #[must_use]
    pub fn connect_timeout(mut self, timeout: Option<Duration>) -> Self {
        self.connect_timeout = timeout;
        self
    }

    /// How long a read or a write of the body may stall (`None`: no limit).
    #[must_use]
    pub fn read_timeout(mut self, timeout: Option<Duration>) -> Self {
        self.read_timeout = timeout;
        self
    }

    /// The clock waits go through (default: [`SystemClock`]; a test passes a clock that
    /// moves without waiting).
    #[must_use]
    pub fn clock(mut self, clock: impl Clock + 'static) -> Self {
        self.clock = Arc::new(clock);
        self
    }

    /// Where waits are reported (default: a line on stderr per wait).
    #[must_use]
    pub fn notifier(mut self, notifier: impl Fn(&str) + Send + Sync + 'static) -> Self {
        self.notifier = Arc::new(notifier);
        self
    }

    /// Reports no waits at all.
    #[must_use]
    pub fn quiet(self) -> Self {
        self.notifier(|_| {})
    }

    /// Chooses what happens to a 401: the hook of this client ([`Unauthorized::Hook`], the
    /// default) or the caller ([`Unauthorized::Caller`], every 401 is
    /// [`Error::Unauthorized`] and the hook is not run).
    #[must_use]
    pub fn unauthorized(mut self, policy: Unauthorized) -> Self {
        self.unauthorized = policy;
        self
    }

    /// The hook for a 401, for every URL (see [`Client::on_unauthorized`]).
    #[must_use]
    pub fn on_unauthorized<F>(self, hook: F) -> Self
    where
        F: for<'a> Fn(&'a Client) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>>
            + Send
            + Sync
            + 'static,
    {
        self.on_unauthorized_for(["*"], hook)
            .expect("\"*\" names every URL")
    }

    /// The hook for a 401, but only for the requests whose URL matches one of `patterns`: `*`
    /// stands for any run of characters and everything else matches itself, over the whole URL
    /// — `"https://api.example.test/*"` for one API, `"*"` for every URL (see
    /// [`Client::on_unauthorized_for`]). A `*` also matches `.`, `/` and `?`, so a pattern is
    /// not a host check: `"*example.test*"` and `"https://*.example.test/*"` can both match
    /// another host whose path contains that text. When the hook must not run for another
    /// host, keep `*` out of the authority and give one pattern per literal host. A 401 the
    /// patterns do not cover, or a 401 with no hook set, is [`Error::Unauthorized`] and the
    /// hook is not run.
    ///
    /// # Errors
    ///
    /// [`Error::Pattern`] when a pattern is empty or only spaces.
    pub fn on_unauthorized_for<I, S, F>(mut self, patterns: I, hook: F) -> Result<Self, Error>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
        F: for<'a> Fn(&'a Client) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>>
            + Send
            + Sync
            + 'static,
    {
        self.hook = Some(Hook {
            patterns: read_patterns(patterns)?,
            run: Arc::new(hook),
        });
        Ok(self)
    }

    /// Makes the client.
    ///
    /// # Panics
    ///
    /// When the HTTP client cannot be built at all (a broken TLS backend), which is not a
    /// condition a caller can do anything about.
    #[must_use]
    pub fn build(self) -> Client {
        let base_url = self.base_url.trim_end_matches('/').to_string();
        let mut builder = reqwest::Client::builder()
            // reqwest follows no redirect for us: `send_following` walks the chain one hop at
            // a time, so each hop can be built with the rule that the cookie and the headers
            // only go to the origin of the base URL. reqwest's own following strips
            // `Authorization` and `Cookie` on a change of host, but nothing else. A 3xx that
            // is not followed is an `Error::Api` like any other status: no status is turned
            // into an error here either — that is what `error_for_status` would do, and the
            // client never calls it.
            .redirect(reqwest::redirect::Policy::none());
        if let Some(timeout) = self.connect_timeout {
            builder = builder.connect_timeout(timeout);
        }
        if let Some(timeout) = self.read_timeout {
            builder = builder.read_timeout(timeout);
        }
        if let Some(proxy) = &self.proxy {
            match reqwest::Proxy::all(proxy) {
                Ok(proxy) => builder = builder.proxy(proxy),
                // A proxy that is not a URL is told, not a panic: `build` has no `Result` to
                // report it in, and a client without a proxy still works. The proxy is not
                // repeated in the message: its URL may hold a username and a password.
                Err(error) => (self.notifier)(&format!(
                    "the proxy could not be read ({error}): the client goes out without a proxy"
                )),
            }
        }
        let http = builder.build().expect("the HTTP client could not be built");
        Client {
            base_url,
            user_agent: self.user_agent,
            http,
            cookie: Mutex::new(self.cookie.filter(|c| !c.is_empty())),
            headers: self.headers,
            cookies: Mutex::new(CookieJar::default()),
            rules: self.rules,
            last_request: Mutex::new(None),
            clock: self.clock,
            redirect: self.redirect,
            unauthorized: self.unauthorized,
            hook: self.hook,
            notifier: self.notifier,
            relogin: AsyncMutex::new(()),
            generation: AtomicU64::new(0),
        }
    }
}

/// The body of a request, as it is sent: bytes that can be sent again, or a stream that
/// cannot.
struct Payload {
    /// What goes out as the body.
    body: Outgoing,
    /// The `Content-Type` the body came with (the one `json` and `form` set).
    content_type: Option<&'static str>,
}

/// What one attempt writes as its body.
enum Outgoing {
    /// Bytes as they are: every attempt copies them, so a retry costs nothing but the copy.
    Bytes(Vec<u8>),
    /// A stream of chunks (feature `stream`): held once and spent on the first attempt, so a
    /// request with one is sent once.
    #[cfg(feature = "stream")]
    Stream(Option<ByteStream>),
}

impl Payload {
    /// The `Content-Type` this body came with.
    fn content_type(&self) -> Option<&'static str> {
        self.content_type
    }

    /// Whether this body survives one attempt: bytes do, a stream does not.
    fn is_one_shot(&self) -> bool {
        match &self.body {
            Outgoing::Bytes(_) => false,
            #[cfg(feature = "stream")]
            Outgoing::Stream(_) => true,
        }
    }

    /// The body of one attempt: the bytes over again, or the stream, which is there only once.
    fn body_for_attempt(&mut self) -> reqwest::Body {
        match &mut self.body {
            Outgoing::Bytes(bytes) => reqwest::Body::from(bytes.clone()),
            #[cfg(feature = "stream")]
            Outgoing::Stream(stream) => match stream.take() {
                Some(stream) => reqwest::Body::wrap_stream(stream),
                // Only reachable if a streamed body were sent twice; it is not (see
                // `is_one_shot`). An empty body is the one thing that cannot leak the rest.
                None => reqwest::Body::from(Vec::new()),
            },
        }
    }
}

/// What one attempt sends: the body (from the request's body, or an empty one) and the
/// `Content-Type` that came with it.
struct Attempt {
    body: reqwest::Body,
    content_type: Option<&'static str>,
}

/// The body of one attempt: bytes are handed over again, a stream is taken out of the payload.
fn one_body(payload: Option<&mut Payload>) -> Attempt {
    let content_type = payload.as_ref().and_then(|payload| payload.content_type());
    let body = payload.map_or_else(
        || reqwest::Body::from(Vec::new()),
        Payload::body_for_attempt,
    );
    Attempt { body, content_type }
}

/// What goes into the body of a [`Request`].
enum Body {
    /// JSON, serialized when the request is sent.
    Json(Result<Vec<u8>, String>),
    /// URL-encoded form fields, encoded when the request is sent.
    Form(Vec<(String, String)>),
    /// Bytes as they are.
    Bytes(Vec<u8>),
    /// A stream of bytes (feature `stream`), sent as it is produced: read once, so the
    /// request is sent once.
    #[cfg(feature = "stream")]
    Stream(ByteStream),
}

/// One request of a [`Client`]: build it, then [`send`](Request::send).
#[must_use = "a request does nothing until it is sent"]
pub struct Request<'a> {
    client: &'a Client,
    method: Method,
    path: String,
    query: Vec<(String, String)>,
    headers: Vec<(String, String)>,
    body: Option<Body>,
    timeout: Option<Duration>,
    /// Set by [`Request::once`]: the request is sent once, whatever the rules say.
    once: bool,
}

impl<'a> Request<'a> {
    fn new(client: &'a Client, method: Method, path: String) -> Self {
        Self {
            client,
            method,
            path,
            query: Vec::new(),
            headers: Vec::new(),
            body: None,
            once: false,
            timeout: None,
        }
    }

    /// Adds a query parameter (`?n=100`).
    pub fn query(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.query.push((name.into(), value.into()));
        self
    }

    /// Adds a header, for this request only.
    pub fn header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.push((name.into(), value.into()));
        self
    }

    /// Sends `value` as JSON (`Content-Type: application/json`).
    pub fn json<T: Serialize>(mut self, value: &T) -> Self {
        self.body =
            Some(Body::Json(serde_json::to_vec(value).map_err(|e| {
                format!("the JSON body could not be made: {e}")
            })));
        self
    }

    /// Sends URL-encoded form fields (`Content-Type: application/x-www-form-urlencoded`).
    pub fn form<I, K, V>(mut self, fields: I) -> Self
    where
        I: IntoIterator<Item = (K, V)>,
        K: Into<String>,
        V: Into<String>,
    {
        self.body = Some(Body::Form(
            fields
                .into_iter()
                .map(|(k, v)| (k.into(), v.into()))
                .collect(),
        ));
        self
    }

    /// Sends `bytes` as they are (the caller sets the `Content-Type` with
    /// [`header`](Self::header) when it matters).
    pub fn body(mut self, bytes: impl Into<Vec<u8>>) -> Self {
        self.body = Some(Body::Bytes(bytes.into()));
        self
    }

    /// Sends `stream` as the body, chunk by chunk, without collecting it first (feature
    /// `stream`).
    ///
    /// The chunks go out as the caller's stream produces them: nothing of the body is held in
    /// memory, which is how an upload too large for it goes out. Over HTTP/1.1 the body has no
    /// `Content-Length` and is sent with `Transfer-Encoding: chunked`. Set the `Content-Type`
    /// with [`header`](Self::header) when it matters.
    ///
    /// **Such a request is sent exactly once.** The bytes leave memory as they are written, so
    /// the body cannot be made a second time: there is no 5xx backoff, no 429 wait-and-retry and
    /// no 401 retry, whatever the [`Rules`] of the URL say. The first answer is the answer — a
    /// status that is not a 2xx comes back as the usual [`Error`] ([`Error::Api`], or
    /// [`Error::Unauthorized`] for a 401 the client does not handle). The interval of the URL is
    /// still waited, since that wait does not need the body.
    ///
    /// A caller that needs the retries has to be able to make the body again: open the source
    /// (the file, the stream it came from) per try, and send one request per try — the second
    /// `body_stream` on a fresh source is the retry.
    ///
    /// ```no_run
    /// use reqwest_toolkit::{Client, Error};
    /// # async fn run(client: &Client, chunks: impl futures_core::Stream<Item = Result<bytes::Bytes, std::io::Error>> + Send + 'static) -> Result<(), Error> {
    /// // one request, one pass over the source: a 500 comes back as Error::Api
    /// client
    ///     .put("/upload")
    ///     .header("Content-Type", "application/octet-stream")
    ///     .body_stream(chunks)
    ///     .send()
    ///     .await?;
    /// # Ok(()) }
    /// ```
    ///
    /// # Errors
    ///
    /// The same as [`Request::send`], and [`Error::Transport`] when the caller's stream breaks
    /// off while the body is being sent.
    #[cfg(feature = "stream")]
    pub fn body_stream<S, E>(mut self, stream: S) -> Self
    where
        S: futures_core::Stream<Item = Result<bytes::Bytes, E>> + Send + 'static,
        E: std::error::Error + Send + Sync + 'static,
    {
        self.body = Some(Body::Stream(widen(stream)));
        self
    }

    /// Overrides the connect and body timeouts of this request (not a whole-request limit;
    /// a large body that keeps moving is not cut off).
    /// Sends this request at most once: no 5xx backoff, no 429 wait and no 401 retry, whatever
    /// the rules of its URL say.
    ///
    /// For a URL that is handed out for one upload only (a presigned storage URL, say): sending
    /// the same bytes twice there is not a retry but a second upload, and the answer of the
    /// first one is gone. The interval of the URL still applies before the send.
    ///
    /// [`Request::send`] documents what a request that is not `once` does.
    pub fn once(mut self) -> Self {
        self.once = true;
        self
    }

    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// Sends the request and reads the whole answer.
    ///
    /// A 429 is waited out and sent again as [`RetryPolicy`] says; a 5xx and a
    /// communication error are retried with a backoff; a 401 goes through the
    /// [`UnauthorizedHook`](Client::on_unauthorized), if there is one, for one more try.
    /// Any other non-2xx status is an [`Error::Api`] carrying status, URL and body.
    ///
    /// # Errors
    ///
    /// [`Error::Api`] when the API answered with a status the client does not accept,
    /// [`Error::Unauthorized`] when the 401 was left to the caller (see
    /// [`Unauthorized`]),
    /// [`Error::Transport`] when no answer was read, [`Error::Url`] for a path that is not
    /// one, [`Error::Body`] when the body could not be made.
    pub async fn send(mut self) -> Result<Response, Error> {
        let payload = self.payload()?;
        let url = build_url(self.client.url(&self.path)?, &self.query);
        self.client
            .execute(
                self.method,
                &url,
                &self.headers,
                payload,
                self.timeout,
                self.once,
            )
            .await
    }

    /// Sends and leaves the body unread: the answer comes back piece by piece (feature
    /// `stream`).
    ///
    /// # Errors
    ///
    /// The same as [`Request::send`], plus [`Error::Transport`] when the body breaks off while
    /// the caller reads it.
    #[cfg(feature = "stream")]
    pub async fn send_stream(mut self) -> Result<StreamResponse, Error> {
        let payload = self.payload()?;
        let url = build_url(self.client.url(&self.path)?, &self.query);
        self.client
            .execute_stream(self.method, &url, &self.headers, payload, self.timeout)
            .await
    }

    /// The body as the transport takes it (a JSON or form body becomes bytes; a stream is
    /// handed over as it came, so it is taken out of this request).
    fn payload(&mut self) -> Result<Option<Payload>, Error> {
        let Some(body) = self.body.take() else {
            return Ok(None);
        };
        Ok(Some(match body {
            Body::Json(bytes) => Payload {
                body: Outgoing::Bytes(bytes.map_err(Error::Body)?),
                content_type: Some("application/json"),
            },
            Body::Form(fields) => Payload {
                body: Outgoing::Bytes(form_encode(&fields).into_bytes()),
                content_type: Some("application/x-www-form-urlencoded"),
            },
            Body::Bytes(bytes) => Payload {
                body: Outgoing::Bytes(bytes),
                content_type: None,
            },
            #[cfg(feature = "stream")]
            Body::Stream(stream) => Payload {
                body: Outgoing::Stream(Some(stream)),
                content_type: None,
            },
        }))
    }
}

/// A whole answer of the API, for a request that succeeded (2xx).
#[derive(Debug, Clone)]
pub struct Response {
    /// The status (2xx).
    pub status: u16,
    /// The URL the answer came from: the one that was sent, or — with
    /// [`Redirect::Follow`] — the last one of the chain.
    pub url: String,
    /// The headers of the answer.
    pub headers: HeaderMap,
    /// The body, as it came.
    pub body: Vec<u8>,
}

impl Response {
    /// Whether the status is a 2xx.
    #[must_use]
    pub fn is_success(&self) -> bool {
        (200..300).contains(&self.status)
    }

    /// The status (2xx).
    #[must_use]
    pub fn status(&self) -> u16 {
        self.status
    }

    /// The URL the answer came from: the one that was sent, or — with
    /// [`Redirect::Follow`] — the last one of the chain (`reqwest::Response::url`).
    #[must_use]
    pub fn url(&self) -> &str {
        &self.url
    }

    /// The body as text (invalid UTF-8 replaced).
    #[must_use]
    pub fn text(&self) -> String {
        String::from_utf8_lossy(&self.body).into_owned()
    }

    /// The body read as JSON.
    ///
    /// # Errors
    ///
    /// [`Error::Body`] when the body is not JSON for `T`.
    pub fn json<T: serde::de::DeserializeOwned>(&self) -> Result<T, Error> {
        serde_json::from_slice(&self.body)
            .map_err(|e| Error::Body(format!("the answer is not the JSON expected: {e}")))
    }
}

/// An answer whose body is still arriving, asked for with `Request::send_stream` (feature
/// `stream`).
///
/// Nothing of the body is held in memory: the caller takes it a piece at a time, which is how
/// a download shows its progress or writes straight to a file.
#[cfg(feature = "stream")]
#[derive(Debug)]
pub struct StreamResponse {
    status: u16,
    headers: HeaderMap,
    inner: reqwest::Response,
}

#[cfg(feature = "stream")]
impl StreamResponse {
    /// The status (2xx).
    #[must_use]
    pub fn status(&self) -> u16 {
        self.status
    }

    /// The headers of the answer.
    #[must_use]
    pub fn headers(&self) -> &HeaderMap {
        &self.headers
    }

    /// The bytes the server said it would send, when it said.
    #[must_use]
    pub fn content_length(&self) -> Option<u64> {
        self.inner.content_length()
    }

    /// The next piece of the body, and `None` once the body has ended.
    ///
    /// # Errors
    ///
    /// [`Error::Transport`] when the body breaks off.
    pub async fn chunk(&mut self) -> Result<Option<Vec<u8>>, Error> {
        self.inner
            .chunk()
            .await
            .map(|chunk| chunk.map(|bytes| bytes.to_vec()))
            .map_err(|e| Error::Transport(format!("the body broke off: {e}")))
    }
}

/// Adds one header to `headers`, or says which one could not be made.
fn header(headers: &mut HeaderMap, name: &str, value: &str, url: &str) -> Result<(), Error> {
    let name = http::header::HeaderName::from_bytes(name.as_bytes())
        .map_err(|e| Error::Url(format!("the request for {url} could not be built: {e}")))?;
    let value = http::header::HeaderValue::from_str(value)
        .map_err(|e| Error::Url(format!("the request for {url} could not be built: {e}")))?;
    headers.append(name, value);
    Ok(())
}

/// The scheme and the authority (host with its port) of an absolute URL.
fn origin_of(url: &str) -> Option<(&str, &str)> {
    let (scheme, rest) = url.split_once("://")?;
    let end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    Some((scheme, &rest[..end]))
}

/// Whether `url` is on the same origin (scheme and authority) as `base`.
///
/// Credentials (the cookie and the headers) are only sent when this is true, so neither
/// another host nor a downgrade from `https` to `http` gets them.
fn same_origin(url: &str, base: &str) -> bool {
    match (origin_of(url), origin_of(base)) {
        (Some((url_scheme, url_authority)), Some((base_scheme, base_authority))) => {
            url_scheme.eq_ignore_ascii_case(base_scheme)
                && url_authority.eq_ignore_ascii_case(base_authority)
        }
        _ => false,
    }
}

/// The URL with the query appended (`base` may already have a `?`).
fn build_url(base: String, query: &[(String, String)]) -> String {
    if query.is_empty() {
        return base;
    }
    let mut url = base;
    url.push(if url.contains('?') { '&' } else { '?' });
    for (index, (name, value)) in query.iter().enumerate() {
        if index > 0 {
            url.push('&');
        }
        url.push_str(&encode(name));
        url.push('=');
        url.push_str(&encode(value));
    }
    url
}

/// Percent-encodes everything but the unreserved characters (a space becomes `%20`).
fn encode(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for byte in text.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(char::from(byte));
            }
            _ => {
                out.push('%');
                out.push_str(&format!("{byte:02X}"));
            }
        }
    }
    out
}

/// URL-encodes form fields: `name=value` joined with `&`, both sides percent-encoded.
fn form_encode(fields: &[(String, String)]) -> String {
    fields
        .iter()
        .map(|(name, value)| format!("{}={}", encode(name), encode(value)))
        .collect::<Vec<_>>()
        .join("&")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_redirect_keeps_the_body_only_for_307_and_308() {
        let mut headers = HeaderMap::new();
        headers.insert(
            http::header::LOCATION,
            "https://other.example.test/x"
                .parse()
                .expect("a header value"),
        );
        let following = Client::builder()
            .base_url("https://api.example.test")
            .redirect(Redirect::Follow { limit: 3 })
            .build();
        // A 302 that answered a POST is sent on as a GET without the body, as a browser does.
        let (to, method, same_body) = following
            .redirect_to(302, &headers, "https://api.example.test/a", &Method::POST)
            .expect("a redirect to follow");
        assert_eq!(to, "https://other.example.test/x");
        assert_eq!(method, Method::GET);
        assert!(!same_body);
        // A 307 keeps both the method and the body.
        let (_, method, same_body) = following
            .redirect_to(307, &headers, "https://api.example.test/a", &Method::POST)
            .expect("a redirect to follow");
        assert_eq!(method, Method::POST);
        assert!(same_body);
        // A location without a scheme is resolved against the URL that was sent.
        let mut relative = HeaderMap::new();
        relative.insert(
            http::header::LOCATION,
            "/b?x=1".parse().expect("a header value"),
        );
        assert_eq!(
            following
                .redirect_to(303, &relative, "https://api.example.test/a/c", &Method::GET)
                .map(|(to, _, _)| to),
            Some("https://api.example.test/b?x=1".to_string())
        );
        // Only an http(s) location is one this client follows.
        assert!(following
            .redirect_to(302, &relative, "ftp://api.example.test/a", &Method::GET)
            .is_none());
        // By default no redirect is followed at all.
        let plain = Client::builder()
            .base_url("https://api.example.test")
            .build();
        assert!(plain
            .redirect_to(302, &headers, "https://api.example.test/a", &Method::GET)
            .is_none());
    }

    #[test]
    fn only_the_origin_of_the_api_gets_the_credentials() {
        assert!(same_origin(
            "https://api.example.test/api/1/users/me",
            "https://api.example.test/api/1"
        ));
        assert!(same_origin(
            "https://API.EXAMPLE.TEST/x",
            "https://api.example.test/api/1"
        ));
        assert!(
            !same_origin(
                "http://api.example.test/x",
                "https://api.example.test/api/1"
            ),
            "a downgrade to http must not get the session"
        );
        assert!(!same_origin(
            "https://api.example.test.evil.test/x",
            "https://api.example.test/api/1"
        ));
        assert!(!same_origin(
            "https://api.example.test:443/x",
            "https://api.example.test/api/1"
        ));
        assert!(!same_origin("/users/me", "https://api.example.test/api/1"));
    }

    #[test]
    fn the_query_is_appended_and_encoded() {
        assert_eq!(build_url("/x".to_string(), &[]), "/x");
        assert_eq!(
            build_url(
                "https://example.test/x".to_string(),
                &[("search".to_string(), "a b&c".to_string())]
            ),
            "https://example.test/x?search=a%20b%26c"
        );
        assert_eq!(
            build_url(
                "/x?y=1".to_string(),
                &[("n".to_string(), "100".to_string())]
            ),
            "/x?y=1&n=100"
        );
    }

    #[test]
    fn a_path_has_to_start_with_a_slash() {
        let client = Client::builder()
            .base_url("https://example.test/api/1/")
            .build();
        assert_eq!(client.base_url(), "https://example.test/api/1");
        assert_eq!(
            client.url("/users/me").unwrap(),
            "https://example.test/api/1/users/me"
        );
        assert!(matches!(client.url("users/me"), Err(Error::Url(_))));
        assert_eq!(client.user_agent(), default_user_agent());
    }

    #[test]
    fn form_fields_are_url_encoded() {
        let fields = vec![
            ("username".to_string(), "a b".to_string()),
            ("password".to_string(), "x/y".to_string()),
        ];
        assert_eq!(form_encode(&fields), "username=a%20b&password=x%2Fy");
    }
}

#[cfg(test)]
mod pattern_tests {
    use super::*;

    const API: &str = "https://api.example.test/1/users/me";

    fn matches(pattern: &str, url: &str) -> bool {
        glob(pattern, url)
    }

    fn a_hook(patterns: &[&str]) -> Hook {
        let run: Arc<UnauthorizedHook> = Arc::new(|_: &Client| Box::pin(async { Ok(()) }));
        Hook {
            patterns: patterns.iter().map(|p| (*p).to_string()).collect(),
            run,
        }
    }

    #[test]
    fn one_star_is_every_url() {
        assert!(matches("*", API));
        assert!(matches("*", "http://127.0.0.1:8080/x"));
        assert!(matches("*", "http://api/x"));
        assert!(matches("*", "https://[::1]/x"));
        // A star matches nothing at all, too.
        assert!(matches("*", ""));
    }

    #[test]
    fn a_url_pattern_covers_only_its_own_prefix() {
        assert!(matches("https://api.example.test/*", API));
        assert!(matches(
            "https://api.example.test/*",
            "https://api.example.test/"
        ));
        // The pattern says what it means: the `/` after the host is part of it.
        assert!(!matches(
            "https://api.example.test/*",
            "https://api.example.test"
        ));
        assert!(matches(
            "https://api.example.test*",
            "https://api.example.test"
        ));
        assert!(!matches(
            "https://api.example.test/*",
            "https://www.api.example.test/1"
        ));
        // A star right after the host is not a way to cover the bare host as well: it
        // swallows what another host continues with. A URL the parser makes always has the
        // `/` of an empty path, so `/*` is the form to write and the bare host is not needed.
        assert!(matches(
            "https://api.example.test*",
            "https://api.example.testmalware.lol/"
        ));
        assert!(!matches(
            "https://api.example.test/*",
            "https://api.example.testmalware.lol/"
        ));
        let api = a_hook(&["https://api.example.test/*"]);
        assert!(api.applies_to("https://api.example.test/"));
        assert!(api.applies_to("https://api.example.test/v1/avatars"));
        assert!(!api.applies_to("https://api.example.test:8443/x"));
        assert!(!matches(
            "https://api.example.test/*",
            "https://api.example.test.evil/"
        ));
        assert!(!matches(
            "https://api.example.test/*",
            "http://api.example.test/1"
        ));
    }

    #[test]
    fn the_path_can_be_named_too() {
        assert!(matches("https://api.example.test/1/*", API));
        assert!(!matches("https://api.example.test/2/*", API));
        assert!(matches("*/users/me", API));
        assert!(!matches("*/users/you", API));
        assert!(matches("https://api.example.test/1/users/*", API));
        assert!(!matches("https://api.example.test/1/users", API));
    }

    #[test]
    fn a_star_inside_the_pattern_matches_any_run() {
        assert!(matches(
            "*vrchat.cloud*",
            "https://api.vrchat.cloud/1/auth/user"
        ));
        assert!(matches("https://*.example.test/*", API));
        assert!(matches("https://*/*users/*", API));
        assert!(!matches("https://*/*/you", API));
        // Two stars in a row, and a star that has to give back characters.
        assert!(matches("**", API));
        assert!(matches("*a*b*", "xxaxxbxx"));
        assert!(!matches("*a*b*c*", "xxaxxbxx"));
    }

    #[test]
    fn everything_but_the_star_matches_itself() {
        assert!(matches(API, API));
        assert!(!matches("https://api.example.test/1", API));
        assert!(!matches("https://api.example.test/1/users/me/", API));
        // `?` is a character of the URL (the query), not a wildcard.
        let asked = "https://api.example.test/1/users?n=1";
        assert!(matches(asked, asked));
        assert!(!matches("https://api.example.test/1/user?", asked));
    }

    #[test]
    fn a_star_in_the_authority_is_not_a_host_check() {
        // `*` is a character wildcard, not a host boundary: it is also happy with the dots
        // of another host and with the path or query.
        assert!(matches(
            "*vrchat.cloud*",
            "https://vrchat.cloud.evil.test/1"
        ));
        assert!(matches(
            "*vrchat.cloud*",
            "https://evil.test/?next=vrchat.cloud"
        ));
        // Anchoring the scheme and the host is not enough while the host itself has a `*`:
        // it can run over the `/` and into the path of another host.
        assert!(matches(
            "https://*.vrchat.cloud/*",
            "https://evil.test/.vrchat.cloud/1"
        ));
        // A host that only has the name as a prefix is still kept out.
        assert!(!matches(
            "https://*.vrchat.cloud/*",
            "https://vrchat.cloud.evil.test/1"
        ));
        assert!(matches(
            "https://*.example.test/*",
            "https://evil.test/.example.test/x"
        ));
        // A literal scheme and host is a host check: the URL has to start with it.
        assert!(!matches(
            "https://api.vrchat.cloud/*",
            "https://evil.test/.api.vrchat.cloud/1"
        ));
        assert!(!matches(
            "https://vrchat.cloud/*",
            "https://vrchat.cloud.evil.test/1"
        ));
    }

    #[test]
    fn a_pattern_that_names_nothing_is_an_error() {
        assert_eq!(
            read_patterns([""]).unwrap_err(),
            Error::Pattern(String::new())
        );
        assert_eq!(
            read_patterns(["  "]).unwrap_err(),
            Error::Pattern("  ".into())
        );
        assert_eq!(
            read_patterns(["", "*"]).unwrap_err(),
            Error::Pattern(String::new())
        );
        // Around the edges the spaces are dropped, not the pattern.
        assert_eq!(read_patterns([" * "]).unwrap(), vec!["*".to_string()]);
        assert_eq!(
            read_patterns(["https://api.example.test/*"]).unwrap(),
            vec!["https://api.example.test/*".to_string()]
        );
    }

    #[test]
    fn setting_a_pattern_that_names_nothing_is_refused() {
        let mut client = Client::builder()
            .base_url("https://api.example.test")
            .build();
        assert!(client
            .on_unauthorized_for([""], |_: &Client| Box::pin(async { Ok(()) }))
            .is_err());
        assert!(client
            .on_unauthorized_for(["https://api.example.test/*"], |_: &Client| Box::pin(
                async { Ok(()) }
            ))
            .is_ok());
    }

    #[test]
    fn a_hook_applies_to_the_urls_its_patterns_cover() {
        let hook = a_hook(&["https://api.example.test/*"]);
        assert!(hook.applies_to(API));
        assert!(!hook.applies_to("https://other.example.test/1"));
        // Any one pattern is enough.
        let hook = a_hook(&[
            "https://other.example.test/*",
            "https://api.example.test/1/*",
        ]);
        assert!(hook.applies_to(API));
        assert!(!hook.applies_to("https://api.example.test/2/x"));
    }
}
