//! An async HTTP client for one REST API: retries, 429 handling, a request interval.
//!
//! Everything that goes to the API goes through a [`Client`]: one client is one session
//! (its `Cookie` header, the headers it was given, and the cookies the API sends back) and one
//! set of waits per URL pattern ([`Rules`]: the retry policy and the request interval of each
//! URL). The client only carries requests and answers — what the API answers is the
//! business of the caller.
//!
//! ```no_run
//! use reqwest_toolkit::{Client, Error};
//!
//! #[tokio::main(flavor = "current_thread")]
//! async fn main() -> Result<(), Error> {
//!     let mut client = Client::builder().base_url("https://api.example.test").cookie("auth=...").build();
//!     // A hook can log in again when the session ends; it gets the client by reference and
//!     // may wait on IO of its own.
//!     client.on_unauthorized(|client| {
//!         Box::pin(async move {
//!             client.set_cookie("auth=...");
//!             Ok(())
//!         })
//!     });
//!     let response = client.get("/users/me").send().await?;
//!     let me: serde_json::Value = response.json()?;
//!     println!("{}", me["displayName"]);
//!     Ok(())
//! }
//! ```
//!
//! # Waiting
//!
//! * A 429 is waited out with `Retry-After` (plus a margin) or the configured
//!   `rate_limit_wait`, up to `rate_limit_tries` waits; a `rate_limit_wait` of zero makes a
//!   429 an error at once.
//! * A 5xx or a communication error is retried with an exponential backoff and jitter, up
//!   to `max_attempts` attempts.
//! * A 401 goes through the [`UnauthorizedHook`](Client::on_unauthorized) once, so the
//!   caller can log in again — or, with [`Unauthorized::Caller`], straight back to the
//!   caller as [`Error::Unauthorized`], which is what a client whose caller owns the
//!   credentials wants.
//! * Every wait goes through [`Clock`], which a test replaces with one that moves without
//!   waiting.
//!
//! The session cookie and the unscoped headers (`header(...)`) are only sent to the origin of
//! the base URL (the same scheme, host and port), and redirects are not followed, so they
//! cannot leak to another host. Three switches change that for a client that needs it — a
//! scrape client that talks to many hosts:
//!
//! * [`ClientBuilder::header_for`] scopes a header by URL patterns, the same kind of pattern
//!   [`Rules`] takes: `header_for(["*"], ..)` is a header for every host (that is what the
//!   default `User-Agent` does), `header_for(["https://a.example/*"], ..)` one for a single
//!   API. An unscoped [`ClientBuilder::header`] keeps to the base origin. The session cookie
//!   of [`ClientBuilder::cookie`] is never widened: it stays a session of the base URL.
//! * [`ClientBuilder::redirect`] with [`Redirect::Follow`] follows up to `limit` redirects and
//!   answers with the last one; [`Response::url`] says which URL that was. Every hop is built
//!   afresh, so a chain that crosses hosts still leaves the session cookie, the headers and
//!   the headers of the one request behind — except the cookies of the jar, which follow
//!   their own hosts as in a browser.
//! * [`ClientBuilder::proxy`] sends every request of the client through one proxy
//!   (`reqwest::Proxy::all`).
//!
//! # Cookies
//!
//! A `Set-Cookie` on **any** answer — a redirect on the way, a 429, the last 2xx — is put in
//! the jar of the client ([`Client::cookies`], [`Client::clear_cookies`]), and the cookies that
//! match a URL ([`Cookie::matches`]: host with its subdomains only when the server named a
//! `Domain`, an IP host only itself, path, and https for a `Secure` one) are sent back on the
//! next request. `Expires` and `Max-Age` are followed, a cookie the server expired is dropped, and
//! `__Host-`/`__Secure-` cookies are only kept when they keep their promises. It is parsed by
//! hand — no dependency on `reqwest`'s cookie store — and nothing of it is written to a disk.
//! The session cookie of [`ClientBuilder::cookie`] is separate from the jar and still goes to
//! the base origin only.
//!
//! See `README.md` of the crate for the defaults and how to change them.

#[cfg(feature = "stream")]
mod byte_stream;
mod client;
mod clock;
mod cookie;
mod error;
mod interval;
mod retry;
mod rules;

#[cfg(feature = "stream")]
pub use client::StreamResponse;
pub use client::{
    default_user_agent, Client, ClientBuilder, Notifier, Redirect, Request, Response, Unauthorized,
    UnauthorizedHook, DEFAULT_CONNECT_TIMEOUT, DEFAULT_READ_TIMEOUT,
};
pub use clock::{Clock, SystemClock};
pub use cookie::Cookie;
pub use error::{ApiError, Error, PatternError};
pub use interval::RequestInterval;
pub use retry::RetryPolicy;
pub use rules::{Rules, Waits};

/// The header map of an answer (re-exported from `http`).
pub use http::{HeaderMap, StatusCode};
