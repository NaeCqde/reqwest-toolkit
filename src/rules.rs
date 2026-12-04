//! Which URLs a client waits for, and how long.

use std::fmt;
use std::time::Duration;

use regex::Regex;
use url::Url;
use urlpattern::{UrlPattern, UrlPatternInit, UrlPatternMatchInput, UrlPatternOptions};

use crate::error::PatternError;
use crate::interval::RequestInterval;
use crate::retry::RetryPolicy;

/// The waits of a client, one set per URL pattern.
///
/// A request is sent with the waits of the **most specific** rule its URL matches, so a URL
/// can be picked out of a wider pattern without the order the rules were given in mattering
/// (the way Cloudflare's routes do it: `example.com/api/*` beats `example.com/*`).
///
/// A URL that matches no rule is sent without an interval, and a failure is sent again at
/// once (the default policy has no waits in it).
///
/// ```
/// use std::time::Duration;
/// use reqwest_toolkit::{RequestInterval, RetryPolicy, Rules, Waits};
///
/// # fn build() -> Result<(), reqwest_toolkit::PatternError> {
/// let rules = Rules::nothing()
///     // Everything in the API waits a second between requests and backs off on 5xx.
///     .rule("https://api.example.test/*", Waits::waited(RequestInterval::new(Duration::from_secs(1)), RetryPolicy {
///         max_attempts: 3,
///         base_delay: Duration::from_millis(500),
///         max_delay: Duration::from_secs(30),
///         ..RetryPolicy::new()
///     }))?
///     // … but this one endpoint is polled, so it goes out as soon as it is asked for.
///     .rule("https://api.example.test/api/1/status", Waits::none())?
///     // The file store takes the long uploads and is not rate limited.
///     .rule("https://files.example.test/*", Waits::none())?;
/// # Ok(())
/// # }
/// ```
///
/// `"*"` is the least specific pattern there is, so it is the fallback for the URLs the
/// other rules do not name, wherever it is written.
#[derive(Debug, Clone, Default)]
pub struct Rules {
    rules: Vec<Rule>,
}

/// What a client does before and after a request: the interval between requests and the
/// retry policy of the ones that fail.
#[derive(Debug, Clone, PartialEq)]
pub struct Waits {
    /// The least time between two requests.
    pub interval: RequestInterval,
    /// How often and how long a failed request is sent again.
    pub retry: RetryPolicy,
}

impl Waits {
    /// Waits for nothing: requests go out as soon as they are made, and a failure is sent
    /// again at once (the default policy has no durations in it).
    #[must_use]
    pub fn none() -> Self {
        Self {
            interval: RequestInterval::new(Duration::ZERO),
            retry: RetryPolicy::new().without_waits(),
        }
    }

    /// Waits between requests, and retries as `retry` says.
    #[must_use]
    pub fn waited(interval: RequestInterval, retry: RetryPolicy) -> Self {
        Self { interval, retry }
    }
}

impl Default for Waits {
    fn default() -> Self {
        Self::none()
    }
}

#[derive(Debug)]
struct Rule {
    source: String,
    pattern: Pattern,
    waits: Waits,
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
            pattern,
            waits: self.waits.clone(),
        }
    }
}

#[derive(Debug)]
enum Pattern {
    /// `"*"`: matches every URL, and is less specific than anything else.
    Any,
    Url(Box<UrlPattern<Regex>>),
}

impl Rules {
    /// No rule: nothing waits.
    #[must_use]
    pub fn nothing() -> Self {
        Self::default()
    }

    /// One rule for every URL: what a client that waits the same way everywhere needs.
    ///
    /// # Errors
    ///
    /// Whatever adding the rule `"*"` fails with (nothing).
    pub fn everywhere(waits: Waits) -> Result<Self, PatternError> {
        Self::nothing().rule("*", waits)
    }

    /// The same rules with one more: `pattern` waited for as `waits` says.
    ///
    /// # Errors
    ///
    /// [`PatternError`] when `pattern` is not a URL pattern.
    pub fn rule(mut self, pattern: &str, waits: Waits) -> Result<Self, PatternError> {
        let compiled = if pattern == "*" {
            Pattern::Any
        } else {
            Pattern::Url(Box::new(compile(pattern)?))
        };
        self.rules.push(Rule {
            source: pattern.to_owned(),
            pattern: compiled,
            waits,
        });
        Ok(self)
    }

    /// The same rules with the `"*"` rule set to `waits`: replaced where it stands, added at
    /// the end when there is none. Being the least specific pattern, it only decides the URLs
    /// no other rule names, whatever order it is in.
    #[must_use]
    pub fn fallback(mut self, waits: Waits) -> Self {
        match self
            .rules
            .iter_mut()
            .find(|rule| matches!(rule.pattern, Pattern::Any))
        {
            Some(rule) => rule.waits = waits,
            None => self.rules.push(Rule {
                source: "*".to_owned(),
                pattern: Pattern::Any,
                waits,
            }),
        }
        self
    }

    /// The waits of the `"*"` rule, added when there is none: what a client that waits the
    /// same way everywhere changes in place.
    pub fn fallback_mut(&mut self) -> &mut Waits {
        if let Some(index) = self
            .rules
            .iter()
            .position(|rule| matches!(rule.pattern, Pattern::Any))
        {
            return &mut self.rules[index].waits;
        }
        self.rules.push(Rule {
            source: "*".to_owned(),
            pattern: Pattern::Any,
            waits: Waits::none(),
        });
        let last = self.rules.len() - 1;
        &mut self.rules[last].waits
    }

    /// The interval of the `"*"` rule, when there is one.
    #[must_use]
    pub fn interval_of_fallback(&self) -> Option<RequestInterval> {
        self.waits_for_fallback().map(|waits| waits.interval)
    }

    /// The retry policy of the `"*"` rule, when there is one.
    #[must_use]
    pub fn retry_of_fallback(&self) -> Option<RetryPolicy> {
        self.waits_for_fallback().map(|waits| waits.retry.clone())
    }

    /// The waits of the `"*"` rule, when there is one.
    #[must_use]
    pub fn waits_for_fallback(&self) -> Option<&Waits> {
        self.rules
            .iter()
            .find(|rule| matches!(rule.pattern, Pattern::Any))
            .map(|rule| &rule.waits)
    }

    /// The waits of `url`: those of the most specific rule it matches, if any.
    ///
    /// Specificity is how much of the pattern is literal text, so `https://a.test/b/*` beats
    /// `https://a.test/*` and both beat `"*"`. Two rules that are equally specific: the one
    /// added first wins.
    #[must_use]
    pub fn waits_for(&self, url: &str) -> Option<&Waits> {
        let url = Url::parse(url).ok()?;
        let mut best: Option<(usize, usize, &Rule)> = None;
        for rule in &self.rules {
            if !rule.matches(&url) {
                continue;
            }
            let (literal, total) = specificity(&rule.source);
            let better = match best {
                None => true,
                Some((best_literal, best_total, _)) => {
                    (literal, total) > (best_literal, best_total)
                }
            };
            if better {
                best = Some((literal, total, rule));
            }
        }
        best.map(|(_, _, rule)| &rule.waits)
    }

    /// How many rules there are.
    #[must_use]
    pub fn len(&self) -> usize {
        self.rules.len()
    }

    /// Whether there is no rule at all (nothing waits).
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.rules.is_empty()
    }

    /// The patterns, in the order they were given.
    pub fn patterns(&self) -> impl Iterator<Item = &str> {
        self.rules.iter().map(|rule| rule.source.as_str())
    }
}

/// How much of a pattern is literal text: the more, the more specific.
fn specificity(source: &str) -> (usize, usize) {
    let literal = source.chars().filter(|c| *c != '*').count();
    (literal, source.chars().count())
}

fn compile(source: &str) -> Result<UrlPattern<Regex>, PatternError> {
    let init =
        UrlPatternInit::parse_constructor_string::<Regex>(source, None).map_err(|error| {
            PatternError {
                pattern: source.to_owned(),
                reason: error.to_string(),
            }
        })?;
    UrlPattern::parse(init, UrlPatternOptions::default()).map_err(|error| PatternError {
        pattern: source.to_owned(),
        reason: error.to_string(),
    })
}

impl Rule {
    fn matches(&self, url: &Url) -> bool {
        match &self.pattern {
            Pattern::Any => true,
            Pattern::Url(pattern) => pattern
                .exec(UrlPatternMatchInput::Url(url.clone()))
                .ok()
                .flatten()
                .is_some(),
        }
    }
}

impl fmt::Display for Rules {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.rules.is_empty() {
            return f.write_str("no rule (nothing waits)");
        }
        for (index, rule) in self.rules.iter().enumerate() {
            if index > 0 {
                f.write_str(", ")?;
            }
            write!(f, "{}", rule.source)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn waited(millis: u64) -> Waits {
        Waits::waited(
            RequestInterval::new(Duration::from_millis(millis)),
            RetryPolicy::new(),
        )
    }

    fn interval_of(rules: &Rules, url: &str) -> Option<u128> {
        rules
            .waits_for(url)
            .map(|waits| waits.interval.min_interval.as_millis())
    }

    #[test]
    fn the_most_specific_rule_wins_whatever_the_order() {
        let rules = Rules::nothing()
            .fallback(waited(300))
            .rule("https://api.example.test/*", waited(100))
            .expect("a pattern")
            .rule("https://api.example.test/api/1/status", waited(7))
            .expect("a pattern");

        assert_eq!(
            interval_of(&rules, "https://api.example.test/api/1/status"),
            Some(7)
        );
        assert_eq!(
            interval_of(&rules, "https://api.example.test/api/1/users"),
            Some(100)
        );
        assert_eq!(interval_of(&rules, "https://elsewhere.test/x"), Some(300));
    }

    #[test]
    fn a_star_is_the_fallback_wherever_it_is_written() {
        let rules = Rules::nothing()
            .fallback(waited(300))
            .rule("https://api.example.test/api/1/status", waited(7))
            .expect("a pattern");
        // The star is first; the narrower rule still wins.
        assert_eq!(
            interval_of(&rules, "https://api.example.test/api/1/status"),
            Some(7)
        );
        assert_eq!(
            interval_of(&rules, "https://api.example.test/api/1/users"),
            Some(300)
        );
    }

    #[test]
    fn a_url_no_rule_names_is_not_waited_for() {
        let rules = Rules::nothing()
            .rule("https://api.example.test/*", waited(100))
            .expect("a pattern");
        assert!(rules.waits_for("https://files.example.test/a").is_none());
        assert!(!rules.is_empty());
    }

    #[test]
    fn a_deeper_host_is_more_specific_than_a_wildcard_host() {
        let rules = Rules::nothing()
            .rule("https://*.example.test/*", waited(1))
            .expect("a pattern")
            .rule("https://api.example.test/*", waited(2))
            .expect("a pattern");
        assert_eq!(interval_of(&rules, "https://api.example.test/x"), Some(2));
        assert_eq!(interval_of(&rules, "https://cdn.example.test/x"), Some(1));
    }

    #[test]
    fn a_pattern_that_cannot_be_read_says_so() {
        let error = Rules::nothing()
            .rule("example.test", Waits::none())
            .expect_err("a bare host has no pattern");
        assert_eq!(error.pattern(), "example.test");
    }

    #[test]
    fn the_fallback_is_replaced_in_place() {
        let rules = Rules::nothing()
            .fallback(waited(10))
            .rule("https://a.test/*", waited(20))
            .expect("a pattern")
            .fallback(waited(30));
        assert_eq!(rules.len(), 2);
        assert_eq!(interval_of(&rules, "https://b.test/x"), Some(30));
    }
}
