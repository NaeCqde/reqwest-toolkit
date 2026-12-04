//! Which URLs a client's waits apply to.

use std::fmt;

use regex::Regex;
use url::Url;
use urlpattern::{UrlPattern, UrlPatternInit, UrlPatternMatchInput, UrlPatternOptions};

/// The URLs whose requests a client waits for (the interval, the backoff, the 429 wait).
///
/// A scope is a list of rules, each a [URL pattern](https://urlpattern.spec.whatwg.org/)
/// and whether the waits apply to it. The first rule a URL matches decides; a URL that
/// matches none is out of scope, and its requests are sent without waiting.
///
/// `"*"` is the last rule whatever order it was given in: it matches every URL, so it is
/// the fallback for the URLs the other rules do not name. Write it when the waits should
/// apply everywhere but a few exceptions:
///
/// ```no_run
/// use reqwest_toolkit::Scope;
///
/// # fn build() -> Result<(), reqwest_toolkit::PatternError> {
/// let scope = Scope::nothing()
///     .include("https://api.vrchat.cloud/*")?   // the API is waited for
///     .exclude("https://api.vrchat.cloud/api/1/status")? // … except this one
///     .include("*")?;                            // and everything else as well
/// # Ok(())
/// # }
/// ```
#[derive(Debug)]
pub struct Scope {
    rules: Vec<Rule>,
    /// No rule at all: every URL is in scope.
    everything: bool,
}

#[derive(Debug)]
struct Rule {
    source: String,
    applies: bool,
    pattern: Pattern,
}

impl Clone for Rule {
    fn clone(&self) -> Self {
        // A pattern is not cloneable in `urlpattern`, and a source that parsed once parses
        // again, so a rule is cloned through its text.
        let pattern = match &self.pattern {
            Pattern::Any => Pattern::Any,
            Pattern::Url(_) => Pattern::Url(Box::new(
                compile(&self.source).expect("a source that compiled before compiles again"),
            )),
        };
        Self {
            source: self.source.clone(),
            applies: self.applies,
            pattern,
        }
    }
}

impl Clone for Scope {
    fn clone(&self) -> Self {
        Self {
            rules: self.rules.clone(),
            everything: self.everything,
        }
    }
}

impl Default for Scope {
    fn default() -> Self {
        Self::everything()
    }
}

#[derive(Debug)]
enum Pattern {
    /// `"*"`: kept last, matches everything.
    Any,
    Url(Box<UrlPattern<Regex>>),
}

impl Scope {
    /// Waits for nothing: every URL is out of scope (until a rule is added).
    pub fn nothing() -> Self {
        Self {
            rules: Vec::new(),
            everything: false,
        }
    }

    /// Waits for everything (the default of a client).
    pub fn everything() -> Self {
        Self {
            rules: Vec::new(),
            everything: true,
        }
    }

    /// Adds a rule that puts `pattern` in scope.
    pub fn include(mut self, pattern: &str) -> Result<Self, PatternError> {
        self.push(pattern, true)?;
        Ok(self)
    }

    /// Adds a rule that takes `pattern` out of scope.
    pub fn exclude(mut self, pattern: &str) -> Result<Self, PatternError> {
        self.push(pattern, false)?;
        Ok(self)
    }

    fn push(&mut self, source: &str, applies: bool) -> Result<(), PatternError> {
        let pattern = if source.trim() == "*" {
            Pattern::Any
        } else {
            Pattern::Url(Box::new(
                compile(source).map_err(|e| PatternError::new(source, e))?,
            ))
        };
        let rule = Rule {
            source: source.to_owned(),
            applies,
            pattern,
        };
        self.everything = false;
        // `"*"` matches everything, so it is the fallback and stays behind the others
        // whatever the order the caller wrote them in.
        match self.rules.iter().position(|r| r.is_any()) {
            Some(index) if !rule.is_any() => self.rules.insert(index, rule),
            _ => self.rules.push(rule),
        }
        Ok(())
    }

    /// Says whether the waits apply to `url`.
    pub fn applies(&self, url: &Url) -> bool {
        if self.everything {
            return true;
        }
        self.rules
            .iter()
            .find(|rule| rule.matches(url))
            .is_some_and(|rule| rule.applies)
    }

    /// The rules as they are written, in the order they are tried.
    pub fn rules(&self) -> impl Iterator<Item = (&str, bool)> {
        self.rules.iter().map(|r| (r.source.as_str(), r.applies))
    }

    /// Whether every URL is in scope and no rule was added.
    pub fn is_everything(&self) -> bool {
        self.everything
    }
}

impl Rule {
    fn is_any(&self) -> bool {
        matches!(self.pattern, Pattern::Any)
    }

    fn matches(&self, url: &Url) -> bool {
        match &self.pattern {
            Pattern::Any => true,
            Pattern::Url(pattern) => pattern
                .test(UrlPatternMatchInput::Url(url.clone()))
                .unwrap_or(false),
        }
    }
}

/// Reads a URL pattern: `"*"` is handled by the caller, the rest is the URLPattern syntax.
fn compile(source: &str) -> Result<UrlPattern<Regex>, urlpattern::Error> {
    let init = UrlPatternInit::parse_constructor_string::<Regex>(source, None)?;
    UrlPattern::<Regex>::parse(init, UrlPatternOptions::default())
}

impl PartialEq for Scope {
    fn eq(&self, other: &Self) -> bool {
        self.everything == other.everything
            && self.rules.len() == other.rules.len()
            && self
                .rules
                .iter()
                .zip(&other.rules)
                .all(|(a, b)| a.source == b.source && a.applies == b.applies)
    }
}

impl Eq for Scope {}

/// A URL pattern that could not be read.
#[derive(Debug)]
pub struct PatternError {
    pattern: String,
    source: urlpattern::Error,
}

impl PatternError {
    fn new(pattern: &str, source: urlpattern::Error) -> Self {
        Self {
            pattern: pattern.to_owned(),
            source,
        }
    }

    /// The pattern as it was written.
    pub fn pattern(&self) -> &str {
        &self.pattern
    }
}

impl fmt::Display for PatternError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "`{}` is not a URL pattern: {}",
            self.pattern, self.source
        )
    }
}

impl std::error::Error for PatternError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.source)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn url(text: &str) -> Url {
        Url::parse(text).expect("a URL")
    }

    #[test]
    fn no_rules_means_everything() {
        let scope = Scope::everything();
        assert!(scope.is_everything());
        assert!(scope.applies(&url("https://api.vrchat.cloud/api/1/users/me")));
    }

    #[test]
    fn nothing_means_nothing_until_a_rule_is_added() {
        let scope = Scope::nothing();
        assert!(!scope.is_everything());
        assert!(!scope.applies(&url("https://api.vrchat.cloud/api/1/users/me")));
    }

    #[test]
    fn a_pattern_covers_its_own_urls_only() {
        let scope = Scope::nothing()
            .include("https://api.vrchat.cloud/*")
            .expect("a pattern");
        assert!(scope.applies(&url("https://api.vrchat.cloud/api/1/users/me")));
        assert!(scope.applies(&url("https://api.vrchat.cloud/")));
        assert!(!scope.applies(&url("https://files.vrchat.cloud/a")));
        assert!(!scope.applies(&url("https://s3.amazonaws.com/bucket/key")));
    }

    #[test]
    fn a_star_is_the_fallback_whatever_order_it_was_written_in() {
        let scope = Scope::nothing()
            .include("*")
            .expect("a star")
            .exclude("https://files.vrchat.cloud/*")
            .expect("a pattern");
        assert_eq!(
            scope.rules().collect::<Vec<_>>(),
            vec![("https://files.vrchat.cloud/*", false), ("*", true)],
            "the star goes last so the exclusion still wins"
        );
        assert!(scope.applies(&url("https://api.vrchat.cloud/api/1/users/me")));
        assert!(!scope.applies(&url("https://files.vrchat.cloud/a")));
    }

    #[test]
    fn the_first_matching_rule_decides() {
        let scope = Scope::nothing()
            .exclude("https://api.vrchat.cloud/api/1/status")
            .expect("a pattern")
            .include("https://api.vrchat.cloud/*")
            .expect("a pattern");
        assert!(!scope.applies(&url("https://api.vrchat.cloud/api/1/status")));
        assert!(scope.applies(&url("https://api.vrchat.cloud/api/1/users/me")));
    }

    #[test]
    fn a_pattern_that_cannot_be_read_is_an_error() {
        let error = Scope::nothing()
            .include("api.vrchat.cloud/*")
            .expect_err("a pattern without a scheme has no base URL");
        assert_eq!(error.pattern(), "api.vrchat.cloud/*");
        assert!(error.to_string().contains("is not a URL pattern"));
    }

    #[test]
    fn a_subdomain_pattern_does_not_cover_the_apex() {
        let scope = Scope::nothing()
            .include("https://*.vrchat.cloud/*")
            .expect("a pattern");
        assert!(scope.applies(&url("https://api.vrchat.cloud/a")));
        assert!(!scope.applies(&url("https://vrchat.cloud/a")));
    }
}
