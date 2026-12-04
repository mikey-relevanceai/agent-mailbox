//! The GitHub review-request watch's target: whose review requests to watch.
//!
//! ```text
//! github.review-requests.<login>
//! e.g.  github.review-requests.octocat
//! ```
//!
//! The watch is per *person*, not per PR — a review request arrives on a PR
//! nobody is watching yet (design/03). So its identity is a GitHub login, parsed
//! once here and carried as itself across the control socket, the same way a
//! [`crate::SlackWatch`] is.

use std::collections::BTreeSet;
use std::fmt;

use serde::{Deserialize, Serialize};

use crate::topic::Topic;

/// Prefix shared by every review-request topic (`github.review-requests.<login>`).
const REVIEW_REQUESTS_PREFIX: &str = "github.review-requests.";

/// GitHub's own cap on a login's length.
const MAX_LOGIN_LEN: usize = 39;

/// Why a string is not a GitHub login this watch accepts.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum GithubLoginError {
    // `@me` is refused rather than resolved: it means whoever the daemon's `gh`
    // is logged in as, which can change under a running watch, and a topic must
    // name one person for as long as the watch exists (design/03).
    #[error(
        "`@me` is not accepted: name the GitHub login (find yours with `gh api user --jq .login`)"
    )]
    Me,
    // The echoed value is a bounded login the caller typed, never content.
    #[error(
        "GitHub login {value:?} is invalid: expected 1-39 letters, digits or hyphens, not starting with a hyphen"
    )]
    Invalid { value: String },
}

/// A GitHub login, lowercased.
///
/// Lowercased because GitHub logins are case-insensitive: `Octocat` and
/// `octocat` are one person, so they must be one watch and one topic, not two
/// pollers that each wake their own subscribers.
///
/// The character rule (ASCII letters, digits, hyphen) is also what makes it safe
/// to splice into a search query: a login can carry no space or `:`, so it cannot
/// smuggle another qualifier into the adapter's search. GitHub's finer rules (no
/// double or trailing hyphen) are GitHub's to enforce; this only guarantees an
/// unambiguous topic segment and an inert query term.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct GithubLogin(String);

impl GithubLogin {
    /// Parse a login as a person typed it.
    pub fn parse(raw: &str) -> Result<Self, GithubLoginError> {
        if raw.eq_ignore_ascii_case("@me") {
            return Err(GithubLoginError::Me);
        }
        let valid = !raw.is_empty()
            && raw.len() <= MAX_LOGIN_LEN
            && !raw.starts_with('-')
            && raw.chars().all(|c| c.is_ascii_alphanumeric() || c == '-');
        if !valid {
            return Err(GithubLoginError::Invalid {
                value: raw.to_string(),
            });
        }
        Ok(Self(raw.to_ascii_lowercase()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// The topic a review-request watch for this login publishes on.
    pub fn review_requests_topic(&self) -> Topic {
        // A login is at most 39 ASCII letters, digits and hyphens, so the
        // assembled topic always satisfies the grammar.
        Topic::parse(format!("{REVIEW_REQUESTS_PREFIX}{}", self.0))
            .expect("a review-request topic is always a valid topic")
    }
}

impl fmt::Display for GithubLogin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl TryFrom<String> for GithubLogin {
    type Error = GithubLoginError;

    fn try_from(raw: String) -> Result<Self, Self::Error> {
        Self::parse(&raw)
    }
}

impl From<GithubLogin> for String {
    fn from(login: GithubLogin) -> Self {
        login.0
    }
}

/// A bound on what an untrusted arg can make us carry. 100 is believed to be
/// GitHub's own cap on a repo name (guessed, not checked against its docs); a
/// longer name names no repo anyway.
const MAX_REPO_NAME_LEN: usize = 100;

/// Why a string is not an `owner/repo` this watch accepts.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum GithubRepoError {
    // The echoed value is a bounded string the caller typed, never content.
    #[error(
        "GitHub repo {value:?} is invalid: expected owner/name, where the owner is a GitHub login and the name is 1-100 letters, digits, '.', '-' or '_'"
    )]
    Invalid { value: String },
}

/// A GitHub repository, `owner/name`, lowercased.
///
/// Lowercased for the reason [`GithubLogin`] is: search treats `repo:RelevanceAI/…`
/// and `repo:relevanceai/…` as one repo (measured 2026-12-04, ADR-0037), so two
/// sessions spelling it differently are asking for the same filter, and the
/// bridge compares filter sets (ADR-0029).
///
/// Like a login, it is spliced into a search query (`repo:<owner>/<name>`), so the
/// character rule is what keeps it inert: no space, `:` or quote can reach the
/// query. The owner follows the login rule; the name allows what GitHub allows in
/// a repo name (letters, digits, `.`, `-`, `_`), minus `.` and `..`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct GithubRepo(String);

impl GithubRepo {
    /// Parse `owner/name` as a person typed it.
    pub fn parse(raw: &str) -> Result<Self, GithubRepoError> {
        let invalid = || GithubRepoError::Invalid {
            value: raw.to_string(),
        };
        let (owner, name) = raw.split_once('/').ok_or_else(invalid)?;
        // `@me` is not an owner either; any login error is this repo's error.
        GithubLogin::parse(owner).map_err(|_| invalid())?;
        let name_ok = !name.is_empty()
            && name.len() <= MAX_REPO_NAME_LEN
            && name != "."
            && name != ".."
            && name
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_'));
        if !name_ok {
            return Err(invalid());
        }
        Ok(Self(raw.to_ascii_lowercase()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for GithubRepo {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl TryFrom<String> for GithubRepo {
    type Error = GithubRepoError;

    fn try_from(raw: String) -> Result<Self, Self::Error> {
        Self::parse(&raw)
    }
}

impl From<GithubRepo> for String {
    fn from(repo: GithubRepo) -> Self {
        repo.0
    }
}

/// Which review requests count: any that reaches the login, or only those that
/// name it (ADR-0037).
///
/// A named pair rather than a `direct_only: bool`, so a call site reads as the
/// GitHub qualifier it picks.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum RequestRoute {
    /// The login by name, or a team it is on: GitHub's `review-requested:`.
    #[default]
    DirectOrTeam,
    /// The login by name only: GitHub's `user-review-requested:`. A PR that asks
    /// for the login by name AND through a team still matches: measured on 2026-12-02
    /// on closed PRs only, and inferred for open ones (ADR-0037).
    Direct,
}

impl RequestRoute {
    fn is_default(&self) -> bool {
        *self == Self::default()
    }
}

/// A review-request watch's filters (ADR-0037): which repos count, and whether a
/// request through a team counts. Both narrow GitHub's search query, so a PR they
/// exclude is never fetched, never stored and never wakes anyone.
///
/// `repos` is an allow list, unlike a Slack watch's `--skip` deny list: empty
/// means every repo. It is a set, so two sessions naming the same repos in a
/// different order ask for the same filters.
///
/// The serde form is persisted in `watch.filters`, so changing it is a schema
/// migration. Both fields are omitted at their defaults, so no filters is `{}`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReviewRequestFilters {
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    repos: BTreeSet<GithubRepo>,
    #[serde(default, skip_serializing_if = "RequestRoute::is_default")]
    route: RequestRoute,
}

impl ReviewRequestFilters {
    pub fn new(repos: impl IntoIterator<Item = GithubRepo>, route: RequestRoute) -> Self {
        Self {
            repos: repos.into_iter().collect(),
            route,
        }
    }

    /// No filters: every repo, direct or team.
    pub fn is_empty(&self) -> bool {
        self.repos.is_empty() && self.route.is_default()
    }

    /// The repos that count, in order; empty means all of them.
    pub fn repos(&self) -> impl Iterator<Item = &GithubRepo> {
        self.repos.iter()
    }

    pub fn route(&self) -> RequestRoute {
        self.route
    }
}

/// The filters in their CLI form (`--repo a/b --repo c/d --direct-only`), empty
/// for none.
impl fmt::Display for ReviewRequestFilters {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut flags: Vec<String> = self.repos.iter().map(|r| format!("--repo {r}")).collect();
        if self.route == RequestRoute::Direct {
            flags.push("--direct-only".to_string());
        }
        f.write_str(&flags.join(" "))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_login_is_lowercased_so_case_variants_are_one_watch() {
        let upper = GithubLogin::parse("Mikey-RelevanceAI").unwrap();
        let lower = GithubLogin::parse("mikey-relevanceai").unwrap();
        assert_eq!(upper, lower);
        assert_eq!(
            upper.review_requests_topic().as_str(),
            "github.review-requests.mikey-relevanceai"
        );
    }

    #[test]
    fn at_me_is_refused_with_a_way_to_find_the_login() {
        assert_eq!(GithubLogin::parse("@me"), Err(GithubLoginError::Me));
        assert_eq!(GithubLogin::parse("@ME"), Err(GithubLoginError::Me));
        assert!(GithubLoginError::Me.to_string().contains("gh api user"));
    }

    /// The character rule is what keeps a login from adding a search qualifier
    /// (`x review-requested:y`, `x:y`) to the adapter's query.
    #[test]
    fn anything_that_could_change_the_search_query_is_refused() {
        for raw in [
            "",
            "-flag",
            "has space",
            "a:b",
            "a/b",
            "a#1",
            "a.b",
            "a\nb",
            "octocat review-requested:someone-else",
            &"a".repeat(MAX_LOGIN_LEN + 1),
        ] {
            assert!(
                matches!(
                    GithubLogin::parse(raw),
                    Err(GithubLoginError::Invalid { .. })
                ),
                "{raw:?} must be refused"
            );
        }
        assert!(GithubLogin::parse(&"a".repeat(MAX_LOGIN_LEN)).is_ok());
    }

    #[test]
    fn deserialising_parses() {
        let login: GithubLogin = serde_json::from_str("\"Octocat\"").unwrap();
        assert_eq!(login.as_str(), "octocat");
        assert!(serde_json::from_str::<GithubLogin>("\"a b\"").is_err());
        assert_eq!(serde_json::to_string(&login).unwrap(), "\"octocat\"");
    }

    #[test]
    fn a_repo_is_lowercased_so_spellings_are_one_filter() {
        let repo = GithubRepo::parse("RelevanceAI/arg").unwrap();
        assert_eq!(repo.as_str(), "relevanceai/arg");
        assert_eq!(repo, GithubRepo::parse("relevanceai/ARG").unwrap());
        assert!(GithubRepo::parse("o/a.b_c-d").is_ok());
    }

    /// A repo is spliced into the search query as `repo:<owner>/<name>`, so
    /// nothing that could add a qualifier or a second term gets through.
    #[test]
    fn a_repo_that_could_change_the_search_query_is_refused() {
        for raw in [
            "",
            "arg",
            "/arg",
            "o/",
            "o/a/b",
            "@me/arg",
            "-o/arg",
            "o/.",
            "o/..",
            "o/a b",
            "o/a:b",
            "o/a\"b",
            "o/arg repo:x/y",
            "o/arg\nis:closed",
            &format!("o/{}", "a".repeat(MAX_REPO_NAME_LEN + 1)),
        ] {
            assert!(GithubRepo::parse(raw).is_err(), "{raw:?} must be refused");
        }
        assert!(GithubRepo::parse(&format!("o/{}", "a".repeat(MAX_REPO_NAME_LEN))).is_ok());
    }

    fn repo(raw: &str) -> GithubRepo {
        GithubRepo::parse(raw).unwrap()
    }

    #[test]
    fn filters_are_a_set_and_none_is_empty() {
        assert!(ReviewRequestFilters::default().is_empty());
        let a = ReviewRequestFilters::new(
            [repo("o/b"), repo("O/A"), repo("o/b")],
            RequestRoute::Direct,
        );
        let b = ReviewRequestFilters::new([repo("o/a"), repo("o/b")], RequestRoute::Direct);
        assert_eq!(a, b);
        assert!(!a.is_empty());
        assert!(!ReviewRequestFilters::new([], RequestRoute::Direct).is_empty());
        assert_eq!(a.to_string(), "--repo o/a --repo o/b --direct-only");
        assert_eq!(ReviewRequestFilters::default().to_string(), "");
    }

    /// The serde form is what `watch.filters` stores; pinned so a change to it
    /// is noticed as the migration it is.
    #[test]
    fn the_stored_form_is_pinned_and_parses_fail_closed() {
        let filters = ReviewRequestFilters::new([repo("RelevanceAI/arg")], RequestRoute::Direct);
        let value = serde_json::to_value(&filters).unwrap();
        assert_eq!(
            value,
            serde_json::json!({ "repos": ["relevanceai/arg"], "route": "direct" })
        );
        assert_eq!(
            serde_json::from_value::<ReviewRequestFilters>(value).unwrap(),
            filters
        );
        assert_eq!(
            serde_json::to_value(ReviewRequestFilters::default()).unwrap(),
            serde_json::json!({})
        );
        for bad in [
            serde_json::json!({ "repos": ["no-slash"] }),
            serde_json::json!({ "route": "team" }),
            serde_json::json!({ "direct_only": true }),
        ] {
            assert!(
                serde_json::from_value::<ReviewRequestFilters>(bad.clone()).is_err(),
                "{bad} must not parse"
            );
        }
    }
}
