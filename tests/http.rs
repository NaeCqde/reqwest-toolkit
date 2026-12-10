//! The waits of the client, measured against a fake API server on the loopback interface and a
//! clock that moves without waiting.
//!
//! Every test here talks to a `TcpListener` of its own on `127.0.0.1`; nothing goes out to
//! the network.

use reqwest_toolkit::{
    Client, Clock, Error, Redirect, RequestInterval, RetryPolicy, Rules, Unauthorized, Waits,
};
use std::future::Future;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// A clock whose sleep only moves the time it reports, and records every wait it was asked
/// for.
struct FakeClock {
    base: Instant,
    elapsed: Mutex<Duration>,
    sleeps: Mutex<Vec<Duration>>,
}

impl FakeClock {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            base: Instant::now(),
            elapsed: Mutex::new(Duration::ZERO),
            sleeps: Mutex::new(Vec::new()),
        })
    }

    fn elapsed(&self) -> Duration {
        *self.elapsed.lock().unwrap()
    }

    fn sleeps(&self) -> Vec<Duration> {
        self.sleeps.lock().unwrap().clone()
    }
}

impl Clock for FakeClock {
    fn now(&self) -> Instant {
        self.base + self.elapsed()
    }

    fn sleep(&self, duration: Duration) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        // Recorded as soon as the wait is asked for, not when the future is polled.
        *self.elapsed.lock().unwrap() += duration;
        self.sleeps.lock().unwrap().push(duration);
        Box::pin(async {})
    }
}

/// One scripted answer of the fake server.
#[derive(Debug, Clone)]
struct Reply {
    status: u16,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl Reply {
    fn new(status: u16) -> Self {
        Self {
            status,
            headers: Vec::new(),
            body: b"{}".to_vec(),
        }
    }

    fn header(mut self, name: &str, value: impl Into<String>) -> Self {
        self.headers.push((name.to_string(), value.into()));
        self
    }

    fn body(mut self, body: impl Into<Vec<u8>>) -> Self {
        self.body = body.into();
        self
    }
}

/// One request the fake server received.
#[derive(Debug, Clone)]
struct Hit {
    method: String,
    path: String,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
    /// The fake clock's time when the request arrived.
    at: Duration,
}

impl Hit {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(n, _)| n.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }
}

/// A fake API on `127.0.0.1`: answers each request with the next scripted reply (the
/// last one repeats), and records what arrived and when.
struct Server {
    base_url: String,
    hits: Arc<Mutex<Vec<Hit>>>,
    replies: Arc<Mutex<Vec<Reply>>>,
}

impl Server {
    fn start(clock: Arc<FakeClock>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("a port on the loopback interface");
        let base_url = format!("http://{}", listener.local_addr().unwrap());
        let hits = Arc::new(Mutex::new(Vec::new()));
        let replies = Arc::new(Mutex::new(Vec::new()));
        let server_hits = Arc::clone(&hits);
        let server_replies = Arc::clone(&replies);
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(stream) = stream else { continue };
                let _ = answer(stream, &server_hits, &server_replies, &clock);
            }
        });
        Self {
            base_url,
            hits,
            replies,
        }
    }

    fn base_url(&self) -> String {
        self.base_url.clone()
    }

    /// The same socket, named `localhost` instead of `127.0.0.1`: for a cookie the two are
    /// different hosts (so a host-only cookie must not travel between them), while both
    /// connections land in this listener.
    fn loopback_url(&self) -> String {
        self.base_url.replacen("127.0.0.1", "localhost", 1)
    }

    /// Scripts the next answer.
    fn reply(&self, reply: Reply) {
        self.replies.lock().unwrap().push(reply);
    }

    fn hits(&self) -> Vec<Hit> {
        self.hits.lock().unwrap().clone()
    }
}

fn reason(status: u16) -> &'static str {
    match status {
        200 => "OK",
        301 => "Moved Permanently",
        302 => "Found",
        303 => "See Other",
        307 => "Temporary Redirect",
        308 => "Permanent Redirect",
        401 => "Unauthorized",
        404 => "Not Found",
        429 => "Too Many Requests",
        500 => "Internal Server Error",
        _ => "Unknown",
    }
}

/// Reads a body the request sent as chunked (`Transfer-Encoding: chunked`), which is how a
/// body of unknown length — a streamed one — goes out.
fn read_chunked(stream: &mut TcpStream) -> std::io::Result<Vec<u8>> {
    let mut body = Vec::new();
    loop {
        let mut size = String::new();
        loop {
            let mut byte = [0u8; 1];
            stream.read_exact(&mut byte)?;
            if byte[0] == b'\n' {
                break;
            }
            if byte[0] != b'\r' {
                size.push(char::from(byte[0]));
            }
        }
        let size = usize::from_str_radix(size.trim(), 16)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
        if size == 0 {
            // The last chunk is followed by the trailer, which is empty here.
            let mut trailer = String::new();
            loop {
                let mut byte = [0u8; 1];
                stream.read_exact(&mut byte)?;
                trailer.push(char::from(byte[0]));
                if trailer.ends_with("\r\n") {
                    return Ok(body);
                }
            }
        }
        let mut chunk = vec![0u8; size];
        stream.read_exact(&mut chunk)?;
        body.extend_from_slice(&chunk);
        let mut crlf = [0u8; 2];
        stream.read_exact(&mut crlf)?;
    }
}

fn answer(
    mut stream: TcpStream,
    hits: &Mutex<Vec<Hit>>,
    replies: &Mutex<Vec<Reply>>,
    clock: &FakeClock,
) -> std::io::Result<()> {
    stream.set_read_timeout(Some(Duration::from_secs(5)))?;
    // The head, byte by byte (small requests only).
    let mut head = Vec::new();
    let mut byte = [0u8; 1];
    while !head.ends_with(b"\r\n\r\n") {
        if stream.read(&mut byte)? == 0 {
            return Ok(());
        }
        head.push(byte[0]);
        if head.len() > 64 * 1024 {
            return Ok(());
        }
    }
    let head = String::from_utf8_lossy(&head).into_owned();
    let mut lines = head.split("\r\n");
    let mut request = lines.next().unwrap_or_default().split_whitespace();
    let method = request.next().unwrap_or_default().to_string();
    let path = request.next().unwrap_or_default().to_string();
    let headers: Vec<(String, String)> = lines
        .filter(|line| !line.is_empty())
        .filter_map(|line| line.split_once(':'))
        .map(|(name, value)| (name.trim().to_lowercase(), value.trim().to_string()))
        .collect();
    // A body whose length is not known up front arrives chunked (`Transfer-Encoding`), which
    // is what a streamed request body goes out as.
    let chunked = headers
        .iter()
        .any(|(name, value)| name == "transfer-encoding" && value.eq_ignore_ascii_case("chunked"));
    let body = if chunked {
        read_chunked(&mut stream)?
    } else {
        let length = headers
            .iter()
            .find(|(name, _)| name == "content-length")
            .and_then(|(_, value)| value.parse::<usize>().ok())
            .unwrap_or(0);
        let mut body = vec![0u8; length];
        if length > 0 {
            stream.read_exact(&mut body)?;
        }
        body
    };
    hits.lock().unwrap().push(Hit {
        method,
        path,
        headers,
        body,
        at: clock.elapsed(),
    });
    let reply = {
        let mut replies = replies.lock().unwrap();
        if replies.len() > 1 {
            replies.remove(0)
        } else if replies.len() == 1 {
            replies[0].clone()
        } else {
            Reply::new(200)
        }
    };
    let mut out = format!(
        "HTTP/1.1 {} {}\r\nContent-Length: {}\r\nConnection: close\r\n",
        reply.status,
        reason(reply.status),
        reply.body.len()
    );
    for (name, value) in &reply.headers {
        out.push_str(&format!("{name}: {value}\r\n"));
    }
    out.push_str("\r\n");
    stream.write_all(out.as_bytes())?;
    stream.write_all(&reply.body)?;
    stream.flush()
}

fn client(server: &Server, clock: Arc<FakeClock>) -> Client {
    Client::builder()
        .base_url(server.base_url())
        .user_agent("reqwest-toolkit-tests/1.0")
        .quiet()
        .clock(clock)
        .build()
}

#[tokio::test]
async fn a_429_waits_what_retry_after_says_plus_the_margin() {
    let clock = FakeClock::new();
    let server = Server::start(Arc::clone(&clock));
    server.reply(Reply::new(429).header("Retry-After", "3"));
    server.reply(Reply::new(200).body(r#"{"ok":true}"#));

    let mut client = client(&server, Arc::clone(&clock));
    client.rules_mut().fallback_mut().retry.rate_limit_wait = Duration::from_secs(3600);
    client.rules_mut().fallback_mut().retry.retry_after_margin = Duration::from_secs(5);
    client.rules_mut().fallback_mut().retry.rate_limit_tries = 5;
    let response = client
        .get("/users/me")
        .send()
        .await
        .expect("the second try succeeds");

    assert_eq!(response.status, 200);
    assert_eq!(
        response.json::<serde_json::Value>().unwrap()["ok"],
        serde_json::json!(true)
    );
    assert_eq!(server.hits().len(), 2);
    assert_eq!(
        clock.sleeps(),
        vec![Duration::from_secs(3 + 5)],
        "Retry-After 3 s plus the 5 s margin"
    );
}

#[tokio::test]
async fn a_429_without_retry_after_waits_the_configured_time() {
    let clock = FakeClock::new();
    let server = Server::start(Arc::clone(&clock));
    server.reply(Reply::new(429));
    server.reply(Reply::new(200));

    let mut client = client(&server, Arc::clone(&clock));
    client.rules_mut().fallback_mut().retry.rate_limit_wait = Duration::from_secs(3600);
    client.rules_mut().fallback_mut().retry.rate_limit_tries = 5;
    client
        .get("/x")
        .send()
        .await
        .expect("the second try succeeds");

    assert_eq!(clock.sleeps(), vec![Duration::from_secs(3600)]);
}

#[tokio::test]
async fn a_429_is_given_up_after_rate_limit_tries() {
    let clock = FakeClock::new();
    let server = Server::start(Arc::clone(&clock));
    server.reply(Reply::new(429));
    let mut client = client(&server, Arc::clone(&clock));
    client.rules_mut().fallback_mut().retry.rate_limit_wait = Duration::from_secs(3600);
    client.rules_mut().fallback_mut().retry.rate_limit_tries = 2;

    let error = client.get("/x").send().await.unwrap_err();

    assert_eq!(error.status(), Some(429));
    assert_eq!(server.hits().len(), 1 + 2, "the first try and two waits");
    assert_eq!(
        clock.sleeps(),
        vec![Duration::from_secs(3600), Duration::from_secs(3600)]
    );
}

#[tokio::test]
async fn a_zero_rate_limit_wait_makes_a_429_an_error_at_once() {
    let clock = FakeClock::new();
    let server = Server::start(Arc::clone(&clock));
    server.reply(Reply::new(429));
    let mut client = client(&server, Arc::clone(&clock));
    client.rules_mut().fallback_mut().retry.rate_limit_wait = Duration::ZERO;

    let error = client.get("/x").send().await.unwrap_err();

    assert_eq!(error.status(), Some(429));
    assert_eq!(server.hits().len(), 1);
    assert!(clock.sleeps().is_empty());
}

#[tokio::test]
async fn a_500_is_retried_with_an_exponential_backoff() {
    let clock = FakeClock::new();
    let server = Server::start(Arc::clone(&clock));
    server.reply(Reply::new(500));
    server.reply(Reply::new(500));
    server.reply(Reply::new(200));
    let mut client = client(&server, Arc::clone(&clock));
    let policy = &mut client.rules_mut().fallback_mut().retry;
    policy.base_delay = Duration::from_millis(100);
    policy.multiplier = 2.0;
    policy.jitter = false;
    policy.max_delay = Duration::from_secs(1);
    policy.max_attempts = 3;

    client
        .get("/x")
        .send()
        .await
        .expect("the third try succeeds");

    assert_eq!(server.hits().len(), 3);
    assert_eq!(
        clock.sleeps(),
        vec![Duration::from_millis(100), Duration::from_millis(200)]
    );
}

#[tokio::test]
async fn the_backoff_stops_at_max_delay_and_then_gives_up() {
    let clock = FakeClock::new();
    let server = Server::start(Arc::clone(&clock));
    server.reply(Reply::new(500));
    let mut client = client(&server, Arc::clone(&clock));
    let policy = &mut client.rules_mut().fallback_mut().retry;
    policy.base_delay = Duration::from_millis(100);
    policy.multiplier = 10.0;
    policy.jitter = false;
    policy.max_delay = Duration::from_millis(150);
    policy.max_attempts = 3;

    let error = client.get("/x").send().await.unwrap_err();

    assert_eq!(error.status(), Some(500));
    assert_eq!(server.hits().len(), 3);
    assert_eq!(
        clock.sleeps(),
        vec![Duration::from_millis(100), Duration::from_millis(150)],
        "the second wait is held at max_delay"
    );
}

#[tokio::test]
async fn the_interval_spaces_the_requests_of_one_client() {
    let clock = FakeClock::new();
    let server = Server::start(Arc::clone(&clock));
    let mut client = client(&server, Arc::clone(&clock));
    client.rules_mut().fallback_mut().interval.min_interval = Duration::from_millis(200);

    for _ in 0..3 {
        client.get("/x").send().await.expect("a 200");
    }

    let hits = server.hits();
    assert_eq!(hits.len(), 3);
    for pair in hits.windows(2) {
        let gap = pair[1].at.saturating_sub(pair[0].at);
        assert!(
            gap >= Duration::from_millis(200),
            "requests were {gap:?} apart"
        );
    }
    assert_eq!(
        hits[0].at,
        Duration::ZERO,
        "the first request does not wait"
    );
    assert_eq!(hits[2].at, Duration::from_millis(400));
}

#[tokio::test]
async fn another_client_does_not_wait_for_this_one() {
    let clock = FakeClock::new();
    let server = Server::start(Arc::clone(&clock));
    let mut first = client(&server, Arc::clone(&clock));
    first.rules_mut().fallback_mut().interval.min_interval = Duration::from_millis(200);
    let second = client(&server, Arc::clone(&clock));

    first.get("/one").send().await.expect("a 200");
    first.get("/two").send().await.expect("a 200");
    assert_eq!(clock.sleeps(), vec![Duration::from_millis(200)]);

    second.get("/three").send().await.expect("a 200");
    assert_eq!(
        clock.sleeps(),
        vec![Duration::from_millis(200)],
        "the second client's first request waits for nothing"
    );
    assert_eq!(server.hits().len(), 3);
}

#[tokio::test]
async fn the_defaults_send_at_once_and_let_a_429_pass_straight_through() {
    let clock = FakeClock::new();
    let server = Server::start(Arc::clone(&clock));
    server.reply(Reply::new(429).header("Retry-After", "3"));
    server.reply(Reply::new(200));

    let error = client(&server, Arc::clone(&clock))
        .get("/x")
        .send()
        .await
        .unwrap_err();

    assert_eq!(error.status(), Some(429));
    assert_eq!(server.hits().len(), 1, "no second try without a policy");
    assert!(clock.sleeps().is_empty(), "the default waits for nothing");
}

#[tokio::test]
async fn a_rewritten_policy_changes_the_wait() {
    let clock = FakeClock::new();
    let server = Server::start(Arc::clone(&clock));
    server.reply(Reply::new(429));
    server.reply(Reply::new(200));

    let mut patient = client(&server, Arc::clone(&clock));
    patient.rules_mut().fallback_mut().retry.rate_limit_wait = Duration::from_secs(3600);
    patient
        .get("/x")
        .send()
        .await
        .expect("a 200 after the wait");
    assert_eq!(clock.sleeps(), vec![Duration::from_secs(3600)]);

    let clock_short = FakeClock::new();
    let server_short = Server::start(Arc::clone(&clock_short));
    server_short.reply(Reply::new(429));
    server_short.reply(Reply::new(200));
    let mut quick = client(&server_short, Arc::clone(&clock_short));
    quick.rules_mut().fallback_mut().retry.rate_limit_wait = Duration::from_millis(50);
    quick.get("/x").send().await.expect("a 200 after the wait");
    assert_eq!(clock_short.sleeps(), vec![Duration::from_millis(50)]);
}

#[tokio::test]
async fn a_401_goes_through_the_hook_once_and_the_request_is_sent_again() {
    let clock = FakeClock::new();
    let server = Server::start(Arc::clone(&clock));
    server.reply(Reply::new(401));
    server.reply(Reply::new(200));
    let calls = Arc::new(AtomicUsize::new(0));

    let mut client = Client::builder()
        .base_url(server.base_url())
        .cookie("auth=old")
        .quiet()
        .clock(Arc::clone(&clock))
        .build();
    let hook_calls = Arc::clone(&calls);
    client.on_unauthorized(move |client| {
        assert_eq!(client.cookie().as_deref(), Some("auth=old"));
        hook_calls.fetch_add(1, Ordering::SeqCst);
        client.set_cookie("auth=new");
        Box::pin(async { Ok(()) })
    });

    client
        .get("/x")
        .send()
        .await
        .expect("the second try succeeds");

    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let hits = server.hits();
    assert_eq!(hits.len(), 2);
    assert_eq!(hits[0].header("cookie"), Some("auth=old"));
    assert_eq!(hits[1].header("cookie"), Some("auth=new"));
}

#[tokio::test]
async fn a_401_without_a_cookie_is_not_logged_in_again() {
    let clock = FakeClock::new();
    let server = Server::start(Arc::clone(&clock));
    server.reply(Reply::new(401));
    let calls = Arc::new(AtomicUsize::new(0));

    let mut client = Client::builder()
        .base_url(server.base_url())
        .quiet()
        .clock(Arc::clone(&clock))
        .build();
    let hook_calls = Arc::clone(&calls);
    client.on_unauthorized(move |_| {
        hook_calls.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Ok(()) })
    });

    let error = client.get("/x").send().await.unwrap_err();

    assert_eq!(error.status(), Some(401));
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(server.hits().len(), 1);
}

#[tokio::test]
async fn a_401_is_retried_only_once() {
    let clock = FakeClock::new();
    let server = Server::start(Arc::clone(&clock));
    server.reply(Reply::new(401));
    let calls = Arc::new(AtomicUsize::new(0));

    let mut client = Client::builder()
        .base_url(server.base_url())
        .cookie("auth=old")
        .quiet()
        .clock(Arc::clone(&clock))
        .build();
    let hook_calls = Arc::clone(&calls);
    client.on_unauthorized(move |client| {
        hook_calls.fetch_add(1, Ordering::SeqCst);
        client.set_cookie("auth=still-old");
        Box::pin(async { Ok(()) })
    });

    let error = client.get("/x").send().await.unwrap_err();

    assert_eq!(error.status(), Some(401));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(server.hits().len(), 2);
}

#[tokio::test]
async fn another_status_is_an_error_without_a_retry() {
    let clock = FakeClock::new();
    let server = Server::start(Arc::clone(&clock));
    server.reply(Reply::new(404).body(r#"{"error":{"message":"not found"}}"#));

    let error = client(&server, Arc::clone(&clock))
        .get("/users/nobody")
        .send()
        .await
        .unwrap_err();

    assert_eq!(error.status(), Some(404));
    let api = error.api().expect("an API error");
    assert_eq!(api.url, format!("{}/users/nobody", server.base_url()));
    assert!(api.text().contains("not found"));
    assert_eq!(server.hits().len(), 1);
    assert!(clock.sleeps().is_empty());
}

#[tokio::test]
async fn the_request_reaches_the_server_as_it_was_built() {
    let clock = FakeClock::new();
    let server = Server::start(Arc::clone(&clock));
    let client = Client::builder()
        .base_url(server.base_url())
        .user_agent("reqwest-toolkit-tests/1.0")
        .header("X-Platform", "standalonewindows")
        .quiet()
        .clock(Arc::clone(&clock))
        .build();

    client
        .post("/avatars")
        .query("n", "100")
        .query("search", "a b")
        .header("X-Test", "1")
        .json(&serde_json::json!({ "name": "x" }))
        .send()
        .await
        .expect("a 200");
    client
        .post("/auth/user")
        .form([("username", "a b"), ("password", "p&q")])
        .send()
        .await
        .expect("a 200");

    let hits = server.hits();
    assert_eq!(hits.len(), 2);
    let json = &hits[0];
    assert_eq!(json.method, "POST");
    assert_eq!(json.path, "/avatars?n=100&search=a%20b");
    assert_eq!(json.header("x-platform"), Some("standalonewindows"));
    assert_eq!(json.header("x-test"), Some("1"));
    assert_eq!(json.header("user-agent"), Some("reqwest-toolkit-tests/1.0"));
    assert_eq!(json.header("content-type"), Some("application/json"));
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&json.body).unwrap(),
        serde_json::json!({ "name": "x" })
    );
    let form = &hits[1];
    assert_eq!(
        form.header("content-type"),
        Some("application/x-www-form-urlencoded")
    );
    assert_eq!(form.body, b"username=a%20b&password=p%26q");
}

#[tokio::test]
async fn the_headers_and_the_cookie_stay_with_the_api() {
    let clock = FakeClock::new();
    let server = Server::start(Arc::clone(&clock));
    let client = Client::builder()
        .base_url(server.base_url())
        .cookie("auth=secret")
        .header("X-Client-Version", "1.0")
        .quiet()
        .clock(Arc::clone(&clock))
        .build();

    client.get("/x").send().await.expect("a 200");
    // A full URL to another host (`localhost` is not `127.0.0.1` as a string): the cookie
    // and the SDK headers must not go there, the request's own header does.
    let elsewhere = server.base_url().replace("127.0.0.1", "localhost");
    client
        .get(format!("{elsewhere}/elsewhere"))
        .header("X-Test", "1")
        .send()
        .await
        .expect("a 200");

    let hits = server.hits();
    assert_eq!(hits[0].header("cookie"), Some("auth=secret"));
    assert_eq!(hits[0].header("x-client-version"), Some("1.0"));
    assert_eq!(hits[1].header("cookie"), None);
    assert_eq!(hits[1].header("x-client-version"), None);
    assert_eq!(hits[1].header("x-test"), Some("1"));
}

#[tokio::test]
async fn a_redirect_is_not_followed_so_credentials_stay_with_the_api() {
    let clock = FakeClock::new();
    let server = Server::start(Arc::clone(&clock));
    let elsewhere = Server::start(Arc::clone(&clock));
    server.reply(Reply::new(302).header("Location", format!("{}/elsewhere", elsewhere.base_url())));
    let client = Client::builder()
        .base_url(server.base_url())
        .cookie("auth=secret")
        .header("X-Client-Version", "1.0")
        .quiet()
        .clock(Arc::clone(&clock))
        .build();

    let error = client.get("/redirect").send().await.unwrap_err();

    assert_eq!(error.status(), Some(302));
    assert_eq!(server.hits().len(), 1);
    assert!(
        elsewhere.hits().is_empty(),
        "the redirect target must not be reached, or it would get the credentials"
    );
}

#[tokio::test]
async fn the_defaults_are_the_ones_documented() {
    let policy = RetryPolicy::default();
    assert_eq!(policy.max_attempts, 3);
    // Every wait is off: a request goes out as soon as it is made.
    assert_eq!(policy.base_delay, Duration::ZERO);
    assert_eq!(policy.max_delay, Duration::ZERO);
    assert!(!policy.jitter);
    assert_eq!(policy.rate_limit_wait, Duration::ZERO);
    assert_eq!(policy.rate_limit_tries, 5);
    assert_eq!(policy.retry_after_margin, Duration::ZERO);
    assert_eq!(policy.retry_after_max, Duration::from_secs(86_400));
    assert!((policy.multiplier - 2.0).abs() < f64::EPSILON);
    assert_eq!(RequestInterval::default().min_interval, Duration::ZERO);
    assert!(!RequestInterval::default().is_enabled());

    let client = Client::builder().build();
    assert_eq!(
        client.base_url(),
        "",
        "a client without a base URL sends full URLs only"
    );
    assert!(matches!(
        client.get("/users/me").send().await,
        Err(Error::Url(_))
    ));
    let client = Client::builder()
        .base_url("https://api.example.test/api/1")
        .build();
    assert_eq!(client.base_url(), "https://api.example.test/api/1");
    assert_eq!(
        client.user_agent(),
        format!("reqwest-toolkit/{}", env!("CARGO_PKG_VERSION"))
    );
    assert!(matches!(
        client.get("users/me").send().await,
        Err(Error::Url(_))
    ));
}

#[tokio::test]
async fn two_401s_at_the_same_time_log_in_once() {
    let clock = FakeClock::new();
    let server = Server::start(Arc::clone(&clock));
    server.reply(Reply::new(401));
    server.reply(Reply::new(401));
    server.reply(Reply::new(200));
    server.reply(Reply::new(200));
    let calls = Arc::new(AtomicUsize::new(0));

    let mut client = Client::builder()
        .base_url(server.base_url())
        .cookie("auth=old")
        .quiet()
        .clock(Arc::clone(&clock))
        .build();
    let hook_calls = Arc::clone(&calls);
    client.on_unauthorized(move |client| {
        let hook_calls = Arc::clone(&hook_calls);
        Box::pin(async move {
            hook_calls.fetch_add(1, Ordering::SeqCst);
            // Hand the other request a turn: it is answered 401 while this login is running.
            tokio::task::yield_now().await;
            client.set_cookie("auth=new");
            Ok(())
        })
    });

    let (first, second) = tokio::join!(client.get("/a").send(), client.get("/b").send());

    let first = first.expect("the first request is sent again after the login");
    let second = second.expect("the second waits for the login and is sent again");
    assert_eq!((first.status, second.status), (200, 200));
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "a burst of 401s logs in once"
    );
    let hits = server.hits();
    assert_eq!(hits.len(), 4);
    let renewed = hits
        .iter()
        .filter(|hit| hit.header("cookie") == Some("auth=new"))
        .count();
    assert_eq!(renewed, 2, "both are sent again with the new cookie");
}

#[tokio::test]
async fn a_401_to_the_logins_own_request_is_the_callers_error() {
    let clock = FakeClock::new();
    let server = Server::start(Arc::clone(&clock));
    server.reply(Reply::new(401));
    server.reply(Reply::new(401));
    let calls = Arc::new(AtomicUsize::new(0));

    let mut client = Client::builder()
        .base_url(server.base_url())
        .cookie("auth=old")
        .quiet()
        .clock(Arc::clone(&clock))
        .build();
    let hook_calls = Arc::clone(&calls);
    client.on_unauthorized(move |client| {
        let hook_calls = Arc::clone(&hook_calls);
        Box::pin(async move {
            hook_calls.fetch_add(1, Ordering::SeqCst);
            // The login itself is answered 401 (a wrong password): the hook fails with it.
            client.get("/auth/user").send().await?;
            Ok(())
        })
    });

    let error = client.get("/x").send().await.unwrap_err();

    assert_eq!(error.status(), Some(401));
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "the hook is not called for its own 401"
    );
    let hits = server.hits();
    assert_eq!(hits.len(), 2);
    assert_eq!(hits[1].path, "/auth/user");
}

#[tokio::test]
async fn a_hook_that_fails_returns_its_own_error_and_the_request_is_not_sent_again() {
    let clock = FakeClock::new();
    let server = Server::start(Arc::clone(&clock));
    server.reply(Reply::new(401));

    let mut client = Client::builder()
        .base_url(server.base_url())
        .cookie("auth=old")
        .quiet()
        .clock(Arc::clone(&clock))
        .build();
    client.on_unauthorized(|_| Box::pin(async { Err(Error::Url("no login today".into())) }));

    let error = client.get("/x").send().await.unwrap_err();

    assert!(matches!(error, Error::Url(message) if message == "no login today"));
    assert_eq!(server.hits().len(), 1, "the request is not sent again");
}

#[tokio::test]
async fn a_401_with_no_hook_at_all_is_the_callers() {
    let clock = FakeClock::new();
    let server = Server::start(Arc::clone(&clock));
    server.reply(Reply::new(401));

    // The default policy is `Unauthorized::Hook`, but nothing was registered: the caller gets
    // the 401 and decides (there is nothing for the client to log in to).
    let client = Client::builder()
        .base_url(server.base_url())
        .cookie("auth=old")
        .quiet()
        .clock(Arc::clone(&clock))
        .build();

    let error = client.get("/x").send().await.unwrap_err();

    assert!(matches!(error, Error::Unauthorized(_)), "got {error:?}");
    assert_eq!(error.status(), Some(401));
    assert_eq!(server.hits().len(), 1, "the request is not sent again");
}

#[tokio::test]
async fn a_hook_for_a_url_runs_for_that_url() {
    let clock = FakeClock::new();
    let server = Server::start(Arc::clone(&clock));
    server.reply(Reply::new(401));
    server.reply(Reply::new(200));
    let calls = Arc::new(AtomicUsize::new(0));
    let port = server.base_url().rsplit(':').next().unwrap().to_string();

    let hook_calls = Arc::clone(&calls);
    let mut client = Client::builder().quiet().clock(Arc::clone(&clock)).build();
    // The port is known only after the server starts, so the pattern takes any.
    client
        .on_unauthorized_for(
            ["http://localhost:*/*", "http://127.0.0.1:*/*"],
            move |client| {
                let hook_calls = Arc::clone(&hook_calls);
                Box::pin(async move {
                    hook_calls.fetch_add(1, Ordering::SeqCst);
                    client.set_cookie("auth=new");
                    Ok(())
                })
            },
        )
        .expect("a pattern");

    client.set_cookie("auth=old");

    let url = format!("http://localhost:{port}/x");
    let answer = client.get(url).send().await.expect("sent again");

    assert_eq!(answer.status, 200);
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "the hook ran for `localhost`"
    );
}

#[tokio::test]
async fn the_caller_policy_leaves_every_401_to_the_caller() {
    let clock = FakeClock::new();
    let server = Server::start(Arc::clone(&clock));
    server.reply(Reply::new(401));
    let calls = Arc::new(AtomicUsize::new(0));

    let hook_calls = Arc::clone(&calls);
    let client = Client::builder()
        .base_url(server.base_url())
        .cookie("auth=old")
        .quiet()
        .clock(Arc::clone(&clock))
        .unauthorized(Unauthorized::Caller)
        .on_unauthorized(move |_| {
            hook_calls.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(()) })
        })
        .build();

    let error = client.get("/x").send().await.unwrap_err();

    assert!(matches!(error, Error::Unauthorized(_)), "got {error:?}");
    assert_eq!(error.status(), Some(401));
    assert_eq!(calls.load(Ordering::SeqCst), 0, "the hook is not run");
    assert_eq!(server.hits().len(), 1, "the request is not sent again");
}

#[tokio::test]
async fn a_401_from_another_host_does_not_run_the_hook() {
    let clock = FakeClock::new();
    let server = Server::start(Arc::clone(&clock));
    server.reply(Reply::new(401));
    let calls = Arc::new(AtomicUsize::new(0));
    let port = server.base_url().rsplit(':').next().unwrap().to_string();

    let hook_calls = Arc::clone(&calls);
    let mut client = Client::builder().quiet().clock(Arc::clone(&clock)).build();
    client
        .on_unauthorized_for(["https://api.example.test/*"], move |_| {
            hook_calls.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(()) })
        })
        .expect("a pattern");
    client.set_cookie("auth=old");

    // The client is given a full URL on a host the hook is not for.
    let url = format!("http://localhost:{port}/x");
    let error = client.get(url).send().await.unwrap_err();

    assert!(matches!(error, Error::Unauthorized(_)), "got {error:?}");
    assert_eq!(calls.load(Ordering::SeqCst), 0, "the hook is not run");
}

#[tokio::test]
async fn a_hook_set_on_the_builder_runs_for_its_host() {
    let clock = FakeClock::new();
    let server = Server::start(Arc::clone(&clock));
    server.reply(Reply::new(401));
    server.reply(Reply::new(200));
    let calls = Arc::new(AtomicUsize::new(0));

    let hook_calls = Arc::clone(&calls);
    let client = Client::builder()
        .base_url(server.base_url())
        .cookie("auth=old")
        .quiet()
        .clock(Arc::clone(&clock))
        .on_unauthorized_for(["http://127.0.0.1:*/*"], move |client| {
            let hook_calls = Arc::clone(&hook_calls);
            Box::pin(async move {
                hook_calls.fetch_add(1, Ordering::SeqCst);
                client.set_cookie("auth=new");
                Ok(())
            })
        })
        .expect("a pattern")
        .build();

    let answer = client.get("/x").send().await.expect("sent again");

    assert_eq!(answer.status, 200);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn an_interval_skips_a_url_no_rule_names() {
    let clock = FakeClock::new();
    let server = Server::start(Arc::clone(&clock));
    let mut client = client(&server, Arc::clone(&clock));
    // Everything is spaced 200 ms apart except this one path, which is free.
    let mut everything = Waits::none();
    everything.interval.min_interval = Duration::from_millis(200);
    client.set_rules(
        Rules::nothing()
            .rule(&format!("{}/skip*", server.base_url()), Waits::none())
            .expect("a pattern")
            .fallback(everything),
    );

    client.get("/x").send().await.expect("a 200");
    client.get("/skip").send().await.expect("a 200");
    client.get("/x").send().await.expect("a 200");

    let hits = server.hits();
    assert_eq!(hits.len(), 3);
    assert_eq!(
        hits[0].at,
        Duration::ZERO,
        "the first request does not wait"
    );
    assert_eq!(
        hits[1].at,
        Duration::ZERO,
        "a request no rule names does not wait"
    );
    assert_eq!(
        hits[2].at,
        Duration::from_millis(200),
        "and it does not count as the previous request either"
    );
}

#[tokio::test]
async fn a_429_a_no_rule_waits_for_is_an_error_at_once() {
    let clock = FakeClock::new();
    let server = Server::start(Arc::clone(&clock));
    server.reply(Reply::new(429).header("Retry-After", "3"));
    server.reply(Reply::new(200));
    let mut client = client(&server, Arc::clone(&clock));
    client.rules_mut().fallback_mut().retry.rate_limit_wait = Duration::from_secs(3600);
    client.set_rules(Rules::nothing());

    let error = client.get("/x").send().await.unwrap_err();

    assert_eq!(error.status(), Some(429));
    assert_eq!(
        server.hits().len(),
        1,
        "no second try for a URL no rule names"
    );
    assert!(
        clock.sleeps().is_empty(),
        "nothing is waited for a URL no rule names"
    );
}

#[cfg(feature = "stream")]
#[tokio::test]
async fn a_streamed_answer_arrives_in_pieces() {
    let clock = FakeClock::new();
    let server = Server::start(Arc::clone(&clock));
    server.reply(Reply::new(200).body("hello, world"));
    let client = client(&server, clock);

    let mut answer = client
        .get("/transfer")
        .send_stream()
        .await
        .expect("send_stream");

    assert_eq!(answer.status(), 200);
    assert_eq!(answer.content_length(), Some(12));
    let mut body = Vec::new();
    while let Some(chunk) = answer.chunk().await.expect("a chunk") {
        body.extend_from_slice(&chunk);
    }
    assert_eq!(body, b"hello, world");
}

#[cfg(feature = "stream")]
#[tokio::test]
async fn a_streamed_answer_waits_out_a_429() {
    let clock = FakeClock::new();
    let server = Server::start(Arc::clone(&clock));
    server.reply(Reply::new(429).header("Retry-After", "2"));
    server.reply(Reply::new(200).body("second try"));

    let mut client = client(&server, Arc::clone(&clock));
    client.rules_mut().fallback_mut().retry.rate_limit_wait = Duration::from_secs(3600);
    client.rules_mut().fallback_mut().retry.rate_limit_tries = 3;
    let mut answer = client
        .get("/transfer")
        .send_stream()
        .await
        .expect("the second try succeeds");

    assert_eq!(answer.status(), 200);
    let mut body = Vec::new();
    while let Some(chunk) = answer.chunk().await.expect("a chunk") {
        body.extend_from_slice(&chunk);
    }
    assert_eq!(body, b"second try");
    assert_eq!(
        server.hits().len(),
        2,
        "the 429 was waited out and sent again"
    );
    assert_eq!(
        clock.sleeps(),
        vec![Duration::from_secs(2)],
        "Retry-After 2 s and no margin"
    );
}

#[cfg(feature = "stream")]
#[tokio::test]
async fn a_streamed_answer_retries_a_5xx() {
    let clock = FakeClock::new();
    let server = Server::start(Arc::clone(&clock));
    server.reply(Reply::new(503));
    server.reply(Reply::new(200).body("second try"));

    let mut client = client(&server, Arc::clone(&clock));
    client.rules_mut().fallback_mut().retry.max_attempts = 3;
    client.rules_mut().fallback_mut().retry.base_delay = Duration::from_millis(500);
    let mut answer = client
        .get("/transfer")
        .send_stream()
        .await
        .expect("the second try succeeds");

    let mut body = Vec::new();
    while let Some(chunk) = answer.chunk().await.expect("a chunk") {
        body.extend_from_slice(&chunk);
    }
    assert_eq!(body, b"second try");
    assert_eq!(server.hits().len(), 2);
    assert_eq!(clock.sleeps(), vec![Duration::from_millis(500)]);
}

#[cfg(feature = "stream")]
#[tokio::test]
async fn a_streamed_answer_that_is_not_a_2xx_is_an_error() {
    let clock = FakeClock::new();
    let server = Server::start(Arc::clone(&clock));
    server.reply(Reply::new(404).body("no such thing"));
    let client = client(&server, clock);

    let error = client
        .get("/missing")
        .send_stream()
        .await
        .expect_err("a 404 is not an answer");

    assert_eq!(error.status(), Some(404));
    assert!(error.to_string().contains("no such thing"));
}

/// A body the client has to write as it goes: the chunks of an upload, made by hand so the
/// tests need no adapter crate.
#[cfg(feature = "stream")]
struct Chunks(std::vec::IntoIter<bytes::Bytes>);

#[cfg(feature = "stream")]
impl Chunks {
    fn of(chunks: &[&'static [u8]]) -> Self {
        Self(
            chunks
                .iter()
                .map(|chunk| bytes::Bytes::from_static(chunk))
                .collect::<Vec<_>>()
                .into_iter(),
        )
    }
}

#[cfg(feature = "stream")]
impl futures_core::Stream for Chunks {
    type Item = Result<bytes::Bytes, std::io::Error>;

    fn poll_next(
        mut self: Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        std::task::Poll::Ready(self.0.next().map(Ok))
    }
}

#[cfg(feature = "stream")]
#[tokio::test]
async fn a_streamed_body_arrives_complete_and_in_order() {
    let clock = FakeClock::new();
    let server = Server::start(Arc::clone(&clock));
    let client = client(&server, clock);

    client
        .put("/upload")
        .header("Content-Type", "application/octet-stream")
        .body_stream(Chunks::of(&[b"first;", b"second;", b"third"]))
        .send()
        .await
        .expect("a 200");

    let hits = server.hits();
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].method, "PUT");
    assert_eq!(hits[0].path, "/upload");
    assert_eq!(
        hits[0].header("content-type"),
        Some("application/octet-stream")
    );
    assert_eq!(
        hits[0].body, b"first;second;third",
        "the chunks arrive complete and in the order they were written"
    );
}

#[tokio::test]
async fn a_once_request_is_sent_once_even_when_the_server_answers_500() {
    let clock = FakeClock::new();
    let server = Server::start(Arc::clone(&clock));
    server.reply(Reply::new(500).body("not now"));
    server.reply(Reply::new(200));
    let mut client = client(&server, Arc::clone(&clock));
    client.rules_mut().fallback_mut().retry.max_attempts = 3;
    client.rules_mut().fallback_mut().retry.base_delay = Duration::from_millis(500);

    let error = client
        .put("/storage/presigned")
        .body(b"payload".to_vec())
        .once()
        .send()
        .await
        .expect_err("the one answer is a 500");

    assert_eq!(error.status(), Some(500));
    assert_eq!(server.hits().len(), 1, "a once request is not sent again");
    assert!(
        clock.sleeps().is_empty(),
        "and it does not wait before giving up"
    );
}

#[tokio::test]
async fn a_once_request_does_not_wait_out_a_429() {
    let clock = FakeClock::new();
    let server = Server::start(Arc::clone(&clock));
    server.reply(Reply::new(429).header("retry-after", "5"));
    server.reply(Reply::new(200));
    let mut client = client(&server, Arc::clone(&clock));
    client.rules_mut().fallback_mut().retry.rate_limit_wait = Duration::from_secs(5);

    let error = client
        .put("/storage/presigned")
        .body(b"payload".to_vec())
        .once()
        .send()
        .await
        .expect_err("the one answer is a 429");

    assert_eq!(error.status(), Some(429));
    assert_eq!(server.hits().len(), 1, "a once request is not sent again");
    assert!(clock.sleeps().is_empty(), "and it ignores retry-after");
}

#[tokio::test]
async fn a_once_request_is_not_sent_again_after_a_401() {
    let clock = FakeClock::new();
    let server = Server::start(Arc::clone(&clock));
    server.reply(Reply::new(401).body("\"Missing Credentials\""));
    server.reply(Reply::new(200));
    let mut client = client(&server, Arc::clone(&clock));
    let called = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&called);
    client
        .on_unauthorized_for(["*"], move |_client: &Client| {
            seen.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(()) })
        })
        .expect("the pattern is a URL glob");

    let error = client
        .put("/storage/presigned")
        .body(b"payload".to_vec())
        .once()
        .send()
        .await
        .expect_err("the one answer is a 401");

    assert_eq!(error.status(), Some(401));
    assert_eq!(server.hits().len(), 1);
    assert_eq!(
        called.load(Ordering::SeqCst),
        0,
        "the hook is not run for a once request"
    );
}

#[cfg(feature = "stream")]
#[tokio::test]
async fn a_streamed_body_is_sent_once_even_when_the_server_answers_500() {
    let clock = FakeClock::new();
    let server = Server::start(Arc::clone(&clock));
    server.reply(Reply::new(500).body("not now"));
    server.reply(Reply::new(200));
    let mut client = client(&server, Arc::clone(&clock));
    client.rules_mut().fallback_mut().retry.max_attempts = 3;
    client.rules_mut().fallback_mut().retry.base_delay = Duration::from_millis(500);

    let error = client
        .put("/upload")
        .body_stream(Chunks::of(&[b"payload"]))
        .send()
        .await
        .expect_err("the one answer is a 500");

    assert_eq!(error.status(), Some(500));
    assert_eq!(
        server.hits().len(),
        1,
        "a body that cannot be made again is not sent again"
    );
    assert_eq!(
        clock.sleeps(),
        Vec::<Duration>::new(),
        "no backoff, since no second try follows"
    );
}

#[cfg(feature = "stream")]
#[tokio::test]
async fn a_streamed_body_does_not_wait_out_a_429() {
    let clock = FakeClock::new();
    let server = Server::start(Arc::clone(&clock));
    server.reply(Reply::new(429).header("Retry-After", "2"));
    server.reply(Reply::new(200));
    let mut client = client(&server, Arc::clone(&clock));
    client.rules_mut().fallback_mut().retry.rate_limit_wait = Duration::from_secs(3600);
    client.rules_mut().fallback_mut().retry.rate_limit_tries = 3;

    let error = client
        .put("/upload")
        .body_stream(Chunks::of(&[b"payload"]))
        .send()
        .await
        .expect_err("a 429 is not waited out for a streamed body");

    assert_eq!(error.status(), Some(429));
    assert_eq!(server.hits().len(), 1);
    assert_eq!(clock.sleeps(), Vec::<Duration>::new());
}

#[cfg(feature = "stream")]
#[tokio::test]
async fn a_streamed_body_is_not_sent_again_after_a_401() {
    let clock = FakeClock::new();
    let server = Server::start(Arc::clone(&clock));
    server.reply(Reply::new(401));
    server.reply(Reply::new(200));
    let calls = Arc::new(AtomicUsize::new(0));
    let mut client = Client::builder()
        .base_url(server.base_url())
        .cookie("auth=old")
        .quiet()
        .clock(Arc::clone(&clock))
        .build();
    let hook_calls = Arc::clone(&calls);
    client.on_unauthorized(move |client| {
        hook_calls.fetch_add(1, Ordering::SeqCst);
        client.set_cookie("auth=new");
        Box::pin(async { Ok(()) })
    });

    let error = client
        .put("/upload")
        .body_stream(Chunks::of(&[b"payload"]))
        .send()
        .await
        .expect_err("the 401 is the caller's");

    assert_eq!(error.status(), Some(401));
    assert_eq!(
        calls.load(Ordering::SeqCst),
        0,
        "the hook does not run: a streamed body cannot follow it"
    );
    let hits = server.hits();
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].header("cookie"), Some("auth=old"));
}

#[cfg(feature = "stream")]
#[tokio::test]
async fn a_streamed_body_goes_out_chunked_without_a_length() {
    let clock = FakeClock::new();
    let server = Server::start(Arc::clone(&clock));
    let client = client(&server, clock);

    client
        .put("/upload")
        .body_stream(Chunks::of(&[b"chunk one", b"chunk two"]))
        .send()
        .await
        .expect("a 200");

    let hits = server.hits();
    assert_eq!(hits.len(), 1);
    assert_eq!(
        hits[0].header("content-length"),
        None,
        "a streamed length is not known up front"
    );
    assert_eq!(hits[0].header("transfer-encoding"), Some("chunked"));
    assert_eq!(hits[0].body, b"chunk onechunk two");
}

#[cfg(feature = "stream")]
#[tokio::test]
async fn a_streamed_body_still_waits_the_interval() {
    let clock = FakeClock::new();
    let server = Server::start(Arc::clone(&clock));
    let mut client = client(&server, Arc::clone(&clock));
    client.rules_mut().fallback_mut().interval.min_interval = Duration::from_millis(200);

    client.get("/x").send().await.expect("a 200");
    client
        .put("/upload")
        .body_stream(Chunks::of(&[b"payload"]))
        .send()
        .await
        .expect("a 200");

    // The interval does not need the body, so a body that cannot be made again still waits.
    assert_eq!(clock.sleeps(), vec![Duration::from_millis(200)]);
    assert_eq!(server.hits().len(), 2);
}

#[tokio::test]
async fn a_header_scoped_to_every_url_reaches_another_host() {
    let clock = FakeClock::new();
    let api = Server::start(Arc::clone(&clock));
    let other = Server::start(Arc::clone(&clock));
    let elsewhere = format!("{}/x", other.base_url());

    let client = Client::builder()
        .base_url(api.base_url())
        .user_agent("scrape/1.0")
        .header("X-Unscoped", "1")
        .header_for(["*"], "X-Scoped", "2")
        .expect("\"*\" is every URL")
        .quiet()
        .clock(Arc::clone(&clock))
        .build();
    client
        .get(elsewhere.clone())
        .send()
        .await
        .expect("the other host answers");
    let hit = other.hits().remove(0);
    assert_eq!(
        hit.header("x-scoped"),
        Some("2"),
        "a header scoped to `*` goes to every host"
    );
    assert_eq!(
        hit.header("x-unscoped"),
        None,
        "a header without a pattern is the base origin's"
    );
    assert_eq!(
        hit.header("user-agent"),
        Some("scrape/1.0"),
        "the user agent says what the client is, so it goes everywhere"
    );

    // The origin of the base URL gets both of them.
    client.get("/x").send().await.expect("the API answers");
    let hit = api.hits().remove(0);
    assert_eq!(hit.header("x-scoped"), Some("2"));
    assert_eq!(hit.header("x-unscoped"), Some("1"));
}

#[tokio::test]
async fn a_header_scoped_to_one_host_does_not_reach_another() {
    let clock = FakeClock::new();
    let api = Server::start(Arc::clone(&clock));
    let other = Server::start(Arc::clone(&clock));

    let client = Client::builder()
        .base_url(api.base_url())
        .header_for([format!("{}/*", api.base_url())], "X-Api-Key", "secret")
        .expect("a pattern")
        .quiet()
        .clock(Arc::clone(&clock))
        .build();
    client
        .get(format!("{}/x", other.base_url()))
        .send()
        .await
        .expect("the other host answers");
    assert_eq!(
        other.hits().remove(0).header("x-api-key"),
        None,
        "a header scoped to the API names the API alone"
    );

    client.get("/x").send().await.expect("the API answers");
    assert_eq!(api.hits().remove(0).header("x-api-key"), Some("secret"));
}

#[tokio::test]
async fn a_pattern_that_names_nothing_is_refused_by_the_builder() {
    let error = Client::builder()
        .header_for([""] as [&str; 1], "X-Scoped", "2")
        .err()
        .expect("an empty pattern names no URL");
    assert!(matches!(error, Error::Pattern(pattern) if pattern.is_empty()));
    // A list with no pattern at all scopes the header to nothing, which is not what was meant.
    assert!(Client::builder()
        .header_for(std::iter::empty::<&str>(), "X-Scoped", "2")
        .is_err());
    // A pattern that is not a URL pattern says so.
    let error = Client::builder()
        .header_for(["example.test"], "X-Scoped", "2")
        .err()
        .expect("a bare host is not a URL pattern");
    assert!(matches!(error, Error::PatternInvalid(_)));
}

#[tokio::test]
async fn a_set_cookie_is_sent_back_to_the_host_that_set_it() {
    let clock = FakeClock::new();
    let server = Server::start(Arc::clone(&clock));
    server.reply(Reply::new(200).header("Set-Cookie", "visited=1; Path=/"));
    server.reply(Reply::new(200));

    let client = client(&server, Arc::clone(&clock));
    client.get("/login").send().await.expect("a 200");
    assert_eq!(
        server.hits()[0].header("cookie"),
        None,
        "nothing is sent before the server sets it"
    );
    let held = client.cookies();
    assert_eq!(held.len(), 1);
    assert_eq!(held[0].name(), "visited");
    assert_eq!(held[0].value(), "1");

    client.get("/users/me").send().await.expect("a 200");
    assert_eq!(
        server.hits()[1].header("cookie"),
        Some("visited=1"),
        "the cookie of the answer comes back with the next request"
    );

    // The jar can be emptied, and the next request is anonymous again.
    client.clear_cookies();
    assert!(client.cookies().is_empty());
    client.get("/x").send().await.expect("a 200");
    assert_eq!(server.hits()[2].header("cookie"), None);
}

#[tokio::test]
async fn a_host_only_cookie_is_not_sent_to_another_host() {
    let clock = FakeClock::new();
    let server = Server::start(Arc::clone(&clock));
    server.reply(Reply::new(200).header("Set-Cookie", "session=1; Path=/"));
    server.reply(Reply::new(200));

    let client = client(&server, Arc::clone(&clock));
    client.get("/login").send().await.expect("a 200");
    // The same listener, named by another host: a cookie without `Domain` is host-only.
    client
        .get(format!("{}/x", server.loopback_url()))
        .send()
        .await
        .expect("the server answers");
    assert_eq!(
        server.hits()[1].header("cookie"),
        None,
        "no Domain attribute: the host that set it and nobody else"
    );
    // The host that set it still gets it.
    client.get("/x").send().await.expect("a 200");
    assert_eq!(server.hits()[2].header("cookie"), Some("session=1"));
}

#[tokio::test]
async fn a_secure_cookie_is_not_sent_over_http() {
    let clock = FakeClock::new();
    let server = Server::start(Arc::clone(&clock));
    server.reply(Reply::new(200).header("Set-Cookie", "session=1; Secure; Path=/"));
    server.reply(Reply::new(200));

    let client = client(&server, Arc::clone(&clock));
    client.get("/login").send().await.expect("a 200");
    assert_eq!(client.cookies().len(), 1, "the cookie is kept");
    assert!(client.cookies()[0].is_secure());

    // The test server speaks http, so the Secure cookie never goes out.
    client.get("/x").send().await.expect("a 200");
    assert_eq!(server.hits()[1].header("cookie"), None);
}

#[tokio::test]
async fn an_expired_cookie_is_not_sent() {
    let clock = FakeClock::new();
    let server = Server::start(Arc::clone(&clock));
    // A cookie that was already gone when it arrived.
    server.reply(Reply::new(200).header(
        "Set-Cookie",
        "old=1; Expires=Sun, 06 Nov 1994 08:49:37 GMT; Path=/",
    ));
    // One that has an hour left.
    server.reply(Reply::new(200).header("Set-Cookie", "keep=1; Max-Age=3600; Path=/"));
    server.reply(Reply::new(200));
    // And one the server takes back.
    server.reply(Reply::new(200).header("Set-Cookie", "keep=1; Max-Age=0; Path=/"));
    server.reply(Reply::new(200));

    let client = client(&server, Arc::clone(&clock));
    client.get("/a").send().await.expect("a 200");
    assert!(client.cookies().is_empty(), "an expired cookie is not kept");

    client.get("/b").send().await.expect("a 200");
    assert_eq!(client.cookies().len(), 1);
    client.get("/c").send().await.expect("a 200");
    assert_eq!(server.hits()[2].header("cookie"), Some("keep=1"));

    client.get("/d").send().await.expect("a 200");
    assert!(
        client.cookies().is_empty(),
        "Max-Age=0 deletes the cookie it names"
    );
    client.get("/e").send().await.expect("a 200");
    assert_eq!(server.hits()[4].header("cookie"), None);
}

#[tokio::test]
async fn the_callers_cookie_only_goes_to_the_base_origin() {
    let clock = FakeClock::new();
    let api = Server::start(Arc::clone(&clock));
    let other = Server::start(Arc::clone(&clock));

    let client = Client::builder()
        .base_url(api.base_url())
        .cookie("auth=secret")
        .quiet()
        .clock(Arc::clone(&clock))
        .build();
    client
        .get(format!("{}/x", other.base_url()))
        .send()
        .await
        .expect("the other host answers");
    assert_eq!(
        other.hits().remove(0).header("cookie"),
        None,
        "the session is the API's only"
    );

    // The API itself still gets the cookie, even from another host name of its own origin
    // is not the point: the origin is scheme, host and port.
    client.get("/x").send().await.expect("the API answers");
    assert_eq!(api.hits().remove(0).header("cookie"), Some("auth=secret"));

    // A new session replaces the old one; the jar is not part of it.
    client.set_cookie("auth=other");
    client.get("/x").send().await.expect("the API answers");
    assert_eq!(api.hits()[1].header("cookie"), Some("auth=other"));
}

#[tokio::test]
async fn the_session_cookie_and_the_jar_are_one_header() {
    let clock = FakeClock::new();
    let server = Server::start(Arc::clone(&clock));
    server.reply(Reply::new(200).header("Set-Cookie", "visited=1; Path=/"));
    server.reply(Reply::new(200));

    let client = Client::builder()
        .base_url(server.base_url())
        .cookie("auth=secret")
        .quiet()
        .clock(Arc::clone(&clock))
        .build();
    client.get("/login").send().await.expect("a 200");
    assert_eq!(server.hits()[0].header("cookie"), Some("auth=secret"));

    client.get("/users/me").send().await.expect("a 200");
    assert_eq!(
        server.hits()[1].header("cookie"),
        Some("auth=secret; visited=1"),
        "one Cookie header, the session first"
    );
}

#[tokio::test]
async fn a_cookie_set_on_a_redirect_is_sent_on_the_next_hop() {
    let clock = FakeClock::new();
    let server = Server::start(Arc::clone(&clock));
    server.reply(
        Reply::new(302)
            .header("Location", "/next")
            .header("Set-Cookie", "step=1; Path=/"),
    );
    server.reply(Reply::new(200));

    let client = Client::builder()
        .base_url(server.base_url())
        .redirect(Redirect::Follow { limit: 5 })
        .quiet()
        .clock(Arc::clone(&clock))
        .build();
    let response = client
        .get("/start")
        .send()
        .await
        .expect("the chain ends on a 200");
    assert_eq!(response.url(), format!("{}/next", server.base_url()));
    let hits = server.hits();
    assert_eq!(hits.len(), 2);
    assert_eq!(hits[0].header("cookie"), None);
    assert_eq!(
        hits[1].header("cookie"),
        Some("step=1"),
        "a cookie set by a redirect is kept before the next hop is built"
    );
}

#[tokio::test]
async fn a_followed_redirect_answers_with_the_url_that_answered() {
    let clock = FakeClock::new();
    let api = Server::start(Arc::clone(&clock));
    let other = Server::start(Arc::clone(&clock));
    let end = format!("{}/final", other.base_url());
    api.reply(Reply::new(302).header("Location", end.clone()));
    other.reply(Reply::new(200).body(r#"{"ok":true}"#));

    let client = Client::builder()
        .base_url(api.base_url())
        .redirect(Redirect::Follow { limit: 5 })
        .quiet()
        .clock(Arc::clone(&clock))
        .build();
    let response = client
        .get("/moved")
        .send()
        .await
        .expect("the redirect is followed");

    assert_eq!(response.status, 200);
    assert_eq!(response.url(), end, "the URL that answered");
    assert_eq!(response.json::<serde_json::Value>().unwrap()["ok"], true);
    assert_eq!(other.hits().len(), 1);
}

#[tokio::test]
async fn a_redirect_to_another_host_carries_neither_the_cookie_nor_the_headers() {
    let clock = FakeClock::new();
    let api = Server::start(Arc::clone(&clock));
    let other = Server::start(Arc::clone(&clock));
    api.reply(Reply::new(302).header("Location", format!("{}/final", other.base_url())));
    other.reply(Reply::new(200));

    let client = Client::builder()
        .base_url(api.base_url())
        .cookie("auth=secret")
        .header("X-Client-Version", "7")
        .redirect(Redirect::Follow { limit: 5 })
        .quiet()
        .clock(Arc::clone(&clock))
        .build();
    let response = client
        .get("/moved")
        .send()
        .await
        .expect("the redirect is followed");

    assert_eq!(response.status, 200);
    // The hop that stayed on the API carried them.
    let first = api.hits().remove(0);
    assert_eq!(first.header("cookie"), Some("auth=secret"));
    assert_eq!(first.header("x-client-version"), Some("7"));
    // The hop to the other host did not.
    let second = other.hits().remove(0);
    assert_eq!(second.header("cookie"), None);
    assert_eq!(second.header("x-client-version"), None);
}

#[tokio::test]
async fn a_redirect_to_another_host_carries_no_request_header_either() {
    let clock = FakeClock::new();
    let api = Server::start(Arc::clone(&clock));
    let other = Server::start(Arc::clone(&clock));
    api.reply(Reply::new(307).header("Location", format!("{}/final", other.base_url())));
    other.reply(Reply::new(200));

    let client = Client::builder()
        .base_url(api.base_url())
        .redirect(Redirect::Follow { limit: 5 })
        .quiet()
        .clock(Arc::clone(&clock))
        .build();
    client
        .get("/moved")
        .header("Authorization", "Bearer secret")
        .send()
        .await
        .expect("the redirect is followed");

    // The caller named the API, not the host the server sent it to: a header of this one
    // request is a credential there and stays there.
    assert_eq!(
        api.hits().remove(0).header("authorization"),
        Some("Bearer secret")
    );
    assert_eq!(other.hits().remove(0).header("authorization"), None);

    // On the caller's own origin it still goes along the chain.
    let api = Server::start(Arc::clone(&clock));
    api.reply(Reply::new(307).header("Location", "/final"));
    api.reply(Reply::new(200));
    let client = Client::builder()
        .base_url(api.base_url())
        .redirect(Redirect::Follow { limit: 5 })
        .quiet()
        .clock(Arc::clone(&clock))
        .build();
    client
        .get("/moved")
        .header("Authorization", "Bearer secret")
        .send()
        .await
        .expect("the redirect is followed");
    assert_eq!(
        api.hits().remove(0).header("authorization"),
        Some("Bearer secret")
    );
    assert_eq!(
        api.hits().remove(0).header("authorization"),
        Some("Bearer secret")
    );
}

#[tokio::test]
async fn a_redirect_is_not_followed_unless_it_is_asked_for() {
    let clock = FakeClock::new();
    let api = Server::start(Arc::clone(&clock));
    let other = Server::start(Arc::clone(&clock));
    api.reply(Reply::new(302).header("Location", format!("{}/final", other.base_url())));

    let client = client(&api, Arc::clone(&clock));
    let error = client.get("/moved").send().await.expect_err("a 3xx");

    match error {
        Error::Api(api) => assert_eq!(api.status, 302),
        other => panic!("a 3xx is Error::Api by default, not {other:?}"),
    }
    assert!(other.hits().is_empty(), "nothing followed the redirect");
}

#[tokio::test]
async fn a_redirect_chain_longer_than_the_limit_is_given_up() {
    let clock = FakeClock::new();
    let api = Server::start(Arc::clone(&clock));
    // One hop more than the limit: each request is answered with a hop to the next.
    api.reply(Reply::new(302).header("Location", "/one"));
    api.reply(Reply::new(302).header("Location", "/two"));
    api.reply(Reply::new(200));

    let mut client = Client::builder()
        .base_url(api.base_url())
        .redirect(Redirect::Follow { limit: 1 })
        .quiet()
        .clock(Arc::clone(&clock))
        .build();
    // A transport error is retried by the default policy: one attempt makes the chain the
    // reason of the error this test looks at.
    client.rules_mut().fallback_mut().retry.max_attempts = 1;
    let error = client
        .get("/moved")
        .send()
        .await
        .expect_err("the chain is longer than 1");

    assert!(
        matches!(error, Error::Transport(ref said) if said.contains("redirected")),
        "{error:?}"
    );
    assert_eq!(api.hits().len(), 2, "the hop after the limit was not sent");
}

#[tokio::test]
async fn a_proxy_that_is_not_a_url_is_told_and_does_not_panic() {
    let clock = FakeClock::new();
    let api = Server::start(Arc::clone(&clock));
    let said = Arc::new(Mutex::new(Vec::new()));
    let told = Arc::clone(&said);

    // Reading the proxy is part of `build`: a URL it cannot be made from is reported to the
    // notifier, not a panic.
    let client = Client::builder()
        .base_url(api.base_url())
        .proxy("://not a proxy")
        .notifier(move |message: &str| told.lock().unwrap().push(message.to_string()))
        .clock(Arc::clone(&clock))
        .build();

    {
        let said = said.lock().unwrap();
        assert!(
            said.iter().any(|message| message.contains("proxy")),
            "the client says the proxy was not read: {said:?}"
        );
    }
    // No proxy was installed, so the request still goes out directly.
    let response = client
        .get("/x")
        .send()
        .await
        .expect("a client without a proxy still works");
    assert_eq!(response.status, 200);
    assert_eq!(api.hits().len(), 1);

    // `proxy_opt(None)` leaves the client without a proxy too.
    let client = Client::builder()
        .base_url(api.base_url())
        .proxy_opt(None)
        .quiet()
        .clock(Arc::clone(&clock))
        .build();
    client.get("/x").send().await.expect("no proxy");
    assert_eq!(api.hits().len(), 2);
}
