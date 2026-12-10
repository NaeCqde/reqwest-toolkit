//! What a request that did not succeed reports.

use std::fmt;

/// A request the API answered with a status the client does not accept.
///
/// Everything that is not a 2xx ends up here except the 429s and the 401s the client
/// handled itself, and the 5xx and communication errors that ran out of attempts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApiError {
    /// The status the API answered with (like `404`).
    pub status: u16,
    /// The URL that was asked, query included.
    pub url: String,
    /// The answer's body, as it came.
    pub body: Vec<u8>,
}

impl ApiError {
    /// The body as text (invalid UTF-8 replaced, and cut short when it is very long).
    #[must_use]
    pub fn text(&self) -> String {
        let text = String::from_utf8_lossy(&self.body);
        const SHOWN: usize = 2000;
        if text.chars().count() <= SHOWN {
            text.into_owned()
        } else {
            let mut cut: String = text.chars().take(SHOWN).collect();
            cut.push('…');
            cut
        }
    }
}

/// Why a request did not succeed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    /// The API answered (429 and 401 retried as far as it could) with a status the client does not accept.
    Api(ApiError),
    /// The API answered 401 and the client did not log in again itself: the
    /// [`Unauthorized`](crate::Unauthorized) policy left it to the caller, the hook's patterns
    /// do not cover the URL, the request carried no cookie, or the 401 came from inside the
    /// hook. Log in and send the request again.
    Unauthorized(ApiError),
    /// The request did not reach an answer: no connection, a broken one, or a timeout.
    Transport(String),
    /// The path is not one this client can turn into a URL (it has to start with `/`).
    Url(String),
    /// A body could not be made (JSON serialization) or read (JSON parsing of the answer).
    Body(String),
    /// A pattern given to [`on_unauthorized_for`](crate::Client::on_unauthorized_for) or to
    /// [`header_for`](crate::ClientBuilder::header_for) names nothing (it is empty or only
    /// spaces, or the list it was in is empty), so what it scoped would never apply.
    Pattern(String),
    /// A pattern given to [`header_for`](crate::ClientBuilder::header_for) is not a URL
    /// pattern.
    PatternInvalid(PatternError),
}

impl Error {
    /// The status, when the API answered.
    #[must_use]
    pub fn status(&self) -> Option<u16> {
        match self {
            Self::Api(e) | Self::Unauthorized(e) => Some(e.status),
            _ => None,
        }
    }

    /// The [`ApiError`], when the API answered.
    #[must_use]
    pub fn api(&self) -> Option<&ApiError> {
        match self {
            Self::Api(e) | Self::Unauthorized(e) => Some(e),
            _ => None,
        }
    }
}

impl From<ApiError> for Error {
    fn from(error: ApiError) -> Self {
        Self::Api(error)
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Api(e) => {
                if e.body.is_empty() {
                    write!(f, "{} answered {}", e.url, e.status)
                } else {
                    write!(f, "{} answered {}: {}", e.url, e.status, e.text())
                }
            }
            Self::Unauthorized(e) => {
                write!(f, "{} answered {}: log in again", e.url, e.status)
            }
            Self::Transport(message) => f.write_str(message),
            Self::Url(message) => f.write_str(message),
            Self::Body(message) => f.write_str(message),
            Self::Pattern(pattern) => write!(
                f,
                "the URL pattern {pattern:?} names no URL: write \"*\" for every URL"
            ),
            Self::PatternInvalid(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for Error {}

/// A URL pattern that could not be read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PatternError {
    pub(crate) pattern: String,
    pub(crate) reason: String,
}

impl PatternError {
    /// The pattern as it was written.
    #[must_use]
    pub fn pattern(&self) -> &str {
        &self.pattern
    }
}

impl fmt::Display for PatternError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "`{}` is not a URL pattern: {}",
            self.pattern, self.reason
        )
    }
}

impl std::error::Error for PatternError {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_api_error_shows_its_status_and_body() {
        let error = Error::Api(ApiError {
            status: 404,
            url: "https://api.example.test/api/1/users/nobody".to_string(),
            body: br#"{"error":{"message":"not found"}}"#.to_vec(),
        });
        assert_eq!(error.status(), Some(404));
        assert_eq!(
            error.to_string(),
            r#"https://api.example.test/api/1/users/nobody answered 404: {"error":{"message":"not found"}}"#
        );
        assert!(error.api().is_some());
    }

    #[test]
    fn a_long_body_is_cut_short() {
        let error = ApiError {
            status: 500,
            url: "https://example.test/x".to_string(),
            body: vec![b'a'; 4000],
        };
        assert!(error.text().chars().count() <= 2001);
    }
}
