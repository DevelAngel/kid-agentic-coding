//! Conventional Commit message building and validation for the
//! `git_commit` tool.
//!
//! The agent submits the structured fields; the server composes the
//! final message — lowercased summary, wrapped body paragraphs,
//! breaking-change note — and refuses the commit while any rule is
//! violated.

use rmcp::schemars::JsonSchema;
use rmcp::serde::{Deserialize, Serialize};
use std::mem;
use thiserror::Error;

#[derive(Debug, Deserialize, Serialize, JsonSchema)]
pub struct CommitParams {
    /// Conventional Commit type.
    #[serde(rename = "type")]
    pub commit_type: CommitType,
    /// Optional scope for the commit.
    #[serde(default)]
    pub scope: Option<String>,
    /// Commit description.
    pub description: String,
    /// Commit body as plain text; blank lines separate paragraphs, each word-wrapped independently.
    pub body: String,
    /// Optional breaking-change note.
    #[serde(default)]
    pub breaking_change_note: Option<String>,
    /// Amend the previous commit instead of creating a new one.
    #[serde(default)]
    pub amend: bool,
}

pub const VALID_COMMIT_TYPES: [&str; 9] = [
    "build", "chore", "ci", "docs", "feat", "fix", "refactor", "style", "test",
];

/// A Conventional Commit type: one of [`VALID_COMMIT_TYPES`].
///
/// The type validates itself on construction and on deserialization,
/// so `build_commit_message` never sees an invalid type.
#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, Eq, PartialEq)]
#[serde(try_from = "String")]
pub struct CommitType(String);

impl CommitType {
    /// Creates the type from a Conventional Commit type name.
    pub fn new(value: &str) -> Result<Self, InvalidCommitType> {
        let value = value.trim();
        if VALID_COMMIT_TYPES.contains(&value) {
            Ok(Self(value.to_owned()))
        } else {
            Err(InvalidCommitType {
                value: value.to_owned(),
            })
        }
    }

    /// The type name.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for CommitType {
    type Error = InvalidCommitType;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::new(&value)
    }
}

/// Why a string is not a [`CommitType`].
#[derive(Debug, Error)]
#[error(
    "invalid commit type: `{value}` (one of {})",
    VALID_COMMIT_TYPES.join(", ")
)]
pub struct InvalidCommitType {
    value: String,
}

#[derive(Debug, Error)]
pub enum CommitMessageError {
    #[error("commit body must not be empty")]
    EmptyBody,
    #[error("commit body must not contain BREAKING CHANGE")]
    BreakingChangeInBody,
    #[error("commit summary is {0} characters long and longer than 50 characters")]
    LongSummary(usize),
    #[error(
        "commit body wraps to {lines} lines ({words} words across {paragraphs} paragraph(s)) \
          and is longer than 12 lines — shorten the paragraphs"
    )]
    TooManyBodyLines {
        lines: usize,
        words: usize,
        paragraphs: usize,
    },
    #[error(
        "breaking change note wraps to {lines} lines ({words} words) and is longer than \
          4 lines — shorten the note"
    )]
    TooManyBreakingChangeLines { lines: usize, words: usize },
}

pub fn build_commit_message(params: &CommitParams) -> Result<String, Vec<CommitMessageError>> {
    let mut errors = Vec::new();
    let paragraphs = split_paragraphs(&remove_commit_metadata(&params.body));

    if paragraphs.iter().all(|paragraph| paragraph.is_empty()) {
        errors.push(CommitMessageError::EmptyBody);
    }
    if paragraphs
        .iter()
        .any(|paragraph| paragraph.contains("BREAKING CHANGE"))
    {
        errors.push(CommitMessageError::BreakingChangeInBody);
    }

    let body_lines = wrap_body_lines(&paragraphs);
    if body_lines.len() > 12 {
        errors.push(CommitMessageError::TooManyBodyLines {
            lines: body_lines.len(),
            words: word_count(&paragraphs),
            paragraphs: paragraphs.len(),
        });
    }

    let breaking_change_lines = params
        .breaking_change_note
        .as_deref()
        .map(wrap_breaking_change_note_lines);
    if let Some(lines) = &breaking_change_lines
        && lines.len() > 4
    {
        errors.push(CommitMessageError::TooManyBreakingChangeLines {
            lines: lines.len(),
            words: params
                .breaking_change_note
                .as_deref()
                .map(|note| note.split_whitespace().count())
                .unwrap_or_default(),
        });
    }

    let description = lowercase_first_char(&params.description);
    let scope = params
        .scope
        .as_deref()
        .map(|scope| format!("({scope})"))
        .unwrap_or_default();
    let breaking = if params.breaking_change_note.is_some() {
        "!"
    } else {
        ""
    };
    let summary = format!(
        "{}{}{}: {description}",
        params.commit_type.as_str(),
        scope,
        breaking
    );

    if summary.chars().count() > 50 {
        errors.push(CommitMessageError::LongSummary(summary.chars().count()));
    }

    if !errors.is_empty() {
        return Err(errors);
    }

    let mut message = format!("{summary}\n\n{}", body_lines.join("\n"));
    if let Some(lines) = &breaking_change_lines {
        message.push_str("\n\nBREAKING CHANGE: ");
        message.push_str(&lines.join("\n    "));
    }
    Ok(message)
}

fn remove_commit_metadata(text: &str) -> String {
    let mut lines = Vec::new();

    for line in text.lines() {
        let lowercase = line.to_ascii_lowercase();
        let trimmed = lowercase.trim_start();
        let is_co_author =
            trimmed.starts_with("co-authored-by:") || trimmed.starts_with("co-authored-by,");
        let is_session_url = lowercase.contains("session")
            && line.split_once("://").is_some_and(|(_, remainder)| {
                remainder
                    .chars()
                    .any(|character| character.is_ascii_alphanumeric())
            });

        if is_co_author || is_session_url {
            while lines
                .last()
                .is_some_and(|line: &&str| line.trim().is_empty())
            {
                lines.pop();
            }
        } else {
            lines.push(line);
        }
    }

    lines.join("\n")
}

/// Splits body text into paragraphs at blank lines, trimming and dropping empty ones.
fn split_paragraphs(text: &str) -> Vec<String> {
    text.split("\n\n")
        .map(str::trim)
        .filter(|paragraph| !paragraph.is_empty())
        .map(str::to_owned)
        .collect()
}

/// Total word count across all body paragraphs — reported alongside a
/// line-count violation so the caller, which cannot predict how many
/// lines its text will wrap to, has a metric it set directly.
fn word_count(paragraphs: &[String]) -> usize {
    paragraphs
        .iter()
        .map(|paragraph| paragraph.split_whitespace().count())
        .sum()
}

/// Word-wraps each paragraph to `72` columns independently and rejoins
/// them with a blank separator line, the same layout a hand-wrapped
/// Conventional Commit body would have.
fn wrap_body_lines(paragraphs: &[String]) -> Vec<String> {
    let mut lines = Vec::new();
    for (index, paragraph) in paragraphs.iter().enumerate() {
        if index > 0 {
            lines.push(String::new());
        }
        lines.extend(wrap_paragraph_lines(paragraph, 72, 72));
    }
    lines
}

fn wrap_breaking_change_note_lines(note: &str) -> Vec<String> {
    wrap_paragraph_lines(note, 54, 68)
}

/// Word-wraps `text` into lines no wider than `first_line_max` for the
/// first line and `rest_max` for every line after it — the two differ
/// for the breaking-change note, which starts mid-line after a prefix.
/// Embedded newlines are treated as ordinary whitespace, same as any
/// other run of spaces.
fn wrap_paragraph_lines(text: &str, first_line_max: usize, rest_max: usize) -> Vec<String> {
    let mut lines = Vec::new();
    let mut line = String::new();

    for word in text.split_whitespace() {
        let max_width = if lines.is_empty() {
            first_line_max
        } else {
            rest_max
        };
        if line.is_empty() {
            line.push_str(word);
        } else if line
            .chars()
            .count()
            .saturating_add(1)
            .saturating_add(word.chars().count())
            <= max_width
        {
            line.push(' ');
            line.push_str(word);
        } else {
            lines.push(mem::take(&mut line));
            line.push_str(word);
        }
    }
    if !line.is_empty() {
        lines.push(line);
    }

    lines
}

fn lowercase_first_char(value: &str) -> String {
    let Some(first) = value.chars().next() else {
        return String::new();
    };
    let Some(word) = value.split_whitespace().next() else {
        return value.to_owned();
    };

    if word.chars().skip(1).any(char::is_uppercase) {
        return value.to_owned();
    }

    let lower = first.to_lowercase().to_string();
    if lower == first.to_string() {
        return value.to_owned();
    }

    format!("{lower}{remaining}", remaining = &value[lower.len()..])
}

#[cfg(test)]
mod tests {
    use super::*;
    use indoc::indoc;
    use serde_json::json;

    fn params(commit_type: &str, description: &str, body: &str) -> CommitParams {
        CommitParams {
            commit_type: CommitType::new(commit_type).expect("a valid commit type"),
            scope: None,
            description: description.to_owned(),
            body: body.to_owned(),
            breaking_change_note: None,
            amend: false,
        }
    }

    #[test]
    fn commit_params_default_to_create_a_new_commit() {
        // The wire format is written by hand on purpose: the test
        // asserts the serde defaults for the absent optional fields,
        // and the typed struct cannot express their absence.
        #[expect(
            clippy::disallowed_macros,
            reason = "the test asserts serde defaults for absent fields, which the typed struct cannot express"
        )]
        let parsed: CommitParams = serde_json::from_value(json!({
            "type": "fix",
            "description": "Review feedback",
            "body": "Address the review feedback.",
        }))
        .expect("commit parameters parse");

        assert!(!parsed.amend);
        assert_eq!(parsed.commit_type.as_str(), "fix");
        assert_eq!(parsed.scope, None);
        assert_eq!(parsed.breaking_change_note, None);
    }

    #[test]
    fn a_commit_type_rejects_unknown_types() {
        let error = CommitType::new("bogus").expect_err("the commit type is rejected");
        assert!(error.to_string().contains("invalid commit type: `bogus`"));
        assert!(error.to_string().contains("feat, fix"));

        #[expect(
            clippy::disallowed_macros,
            reason = "the invalid type cannot be built through the typed struct"
        )]
        let parsed = serde_json::from_value::<CommitParams>(json!({
            "type": "bogus",
            "description": "A change",
            "body": "A body.",
        }));
        assert!(parsed.is_err());
    }

    #[test]
    fn build_commit_message_removes_co_author_trailers_and_preceding_blank_lines() {
        let message = build_commit_message(&params(
            "fix",
            "Clean commit metadata",
            indoc! {"
                Keep this paragraph.

                Co-Authored-By: Example <example@example.com>

                co-authored-by, Another <another@example.com>

                Keep this too.
            "},
        ))
        .expect("the commit message builds");

        assert_eq!(
            message,
            indoc! {"
                fix: clean commit metadata

                Keep this paragraph.

                Keep this too.
            "}
            .trim_end()
        );
    }

    #[test]
    fn build_commit_message_removes_session_lines_with_any_url() {
        let message = build_commit_message(&params(
            "fix",
            "Clean session metadata",
            indoc! {"
                Keep this paragraph.

                Claude Session: https://example.com/session/123

                SESSION link: http://other.example/path

                Keep this too.
            "},
        ))
        .expect("the commit message builds");

        assert_eq!(
            message,
            indoc! {"
                fix: clean session metadata

                Keep this paragraph.

                Keep this too.
            "}
            .trim_end()
        );
    }

    #[test]
    fn build_commit_message_keeps_session_without_url_and_unrelated_urls() {
        let message = build_commit_message(&params(
            "fix",
            "Keep regular body lines",
            indoc! {"
                A session without a URL stays.

                A URL without metadata stays: https://example.com/path
            "},
        ))
        .expect("the commit message builds");

        assert_eq!(
            message,
            indoc! {"
                fix: keep regular body lines

                A session without a URL stays.

                A URL without metadata stays: https://example.com/path
            "}
            .trim_end()
        );
    }

    #[test]
    fn build_commit_message_normalizes_description_and_breaking_change() {
        let mut parsed = params(
            "feat",
            "Improve commit handling",
            "Handle commit messages centrally.",
        );
        parsed.scope = Some("session".to_owned());
        parsed.breaking_change_note = Some("The commit input is now structured.".to_owned());

        let message = build_commit_message(&parsed).expect("the commit message builds");

        assert_eq!(
            message,
            indoc! {"
                feat(session)!: improve commit handling

                Handle commit messages centrally.

                BREAKING CHANGE: The commit input is now structured.
            "}
            .trim_end()
        );
    }

    #[test]
    fn build_commit_message_reports_multiple_violations() {
        let errors = build_commit_message(&params(
            "feat",
            "A very long description that makes the summary too long",
            "BREAKING CHANGE",
        ))
        .expect_err("the commit message is rejected");

        assert_eq!(errors.len(), 2);
        assert!(
            errors
                .iter()
                .any(|error| error.to_string().contains("summary"))
        );
        assert!(
            errors
                .iter()
                .any(|error| error.to_string().contains("BREAKING CHANGE"))
        );
    }

    #[test]
    fn build_commit_message_rejects_a_body_with_too_many_lines() {
        let errors = build_commit_message(&params(
            "fix",
            "Trim the body",
            &vec!["line"; 13].join("\n\n"),
        ))
        .expect_err("the commit message is rejected");

        assert!(
            errors
                .iter()
                .any(|error| error.to_string().contains("shorten the paragraphs"))
        );
    }

    #[test]
    fn build_commit_message_rejects_an_empty_body() {
        let errors = build_commit_message(&params("fix", "No body", "   "))
            .expect_err("the commit message is rejected");

        assert!(
            errors
                .iter()
                .any(|error| { matches!(error, CommitMessageError::EmptyBody) })
        );
    }

    #[test]
    fn build_commit_message_rejects_a_breaking_change_note_with_too_many_lines() {
        let mut parsed = params("feat", "Break something", "Explain the break.");
        parsed.breaking_change_note = Some("word ".repeat(60).trim_end().to_owned());

        let errors = build_commit_message(&parsed).expect_err("the commit message is rejected");

        assert!(
            errors
                .iter()
                .any(|error| error.to_string().contains("longer than 4 lines"))
        );
    }

    #[test]
    fn too_many_body_lines_error_reports_word_and_paragraph_count() {
        let errors = build_commit_message(&params(
            "fix",
            "Trim the body",
            &vec!["one two three four"; 13].join("\n\n"),
        ))
        .expect_err("the commit message is rejected");

        assert!(errors.iter().any(|error| {
            let message = error.to_string();
            message.contains("52 words") && message.contains("13 paragraph")
        }));
    }

    #[test]
    fn too_many_breaking_change_lines_error_reports_word_count() {
        let mut parsed = params("feat", "Break something", "Explain the break.");
        parsed.breaking_change_note = Some("word ".repeat(60).trim_end().to_owned());

        let errors = build_commit_message(&parsed).expect_err("the commit message is rejected");

        assert!(
            errors
                .iter()
                .any(|error| error.to_string().contains("60 words"))
        );
    }

    #[test]
    fn build_commit_message_splits_body_paragraphs_on_blank_lines() {
        let message = build_commit_message(&params(
            "fix",
            "Explain in two paragraphs",
            indoc! {"
                First paragraph.

                Second paragraph.
            "},
        ))
        .expect("the commit message builds");

        assert_eq!(
            message,
            indoc! {"
                fix: explain in two paragraphs

                First paragraph.

                Second paragraph.
            "}
            .trim_end()
        );
    }

    #[test]
    fn build_commit_message_collapses_embedded_newlines_in_a_paragraph() {
        let message = build_commit_message(&params(
            "fix",
            "Rewrap a pre-broken paragraph",
            indoc! {"
                Line one
                line two
                line three
            "},
        ))
        .expect("the commit message builds");

        assert_eq!(
            message,
            indoc! {"
                fix: rewrap a pre-broken paragraph

                Line one line two line three
            "}
            .trim_end()
        );
    }

    #[test]
    fn lowercase_first_char_handles_empty_and_unicode_text() {
        assert_eq!(lowercase_first_char(""), "");
        assert_eq!(lowercase_first_char("Review"), "review");
        assert_eq!(lowercase_first_char("Änderung"), "änderung");
    }

    #[test]
    fn lowercase_first_char_preserves_acronyms() {
        assert_eq!(lowercase_first_char("Add"), "add");
        assert_eq!(lowercase_first_char("XML parser"), "XML parser");
    }

    #[test]
    fn breaking_change_note_wraps_and_indents_continuation_lines() {
        let note = "This breaking change note is deliberately long enough to wrap across multiple lines while keeping continuation lines indented.";

        assert_eq!(
            wrap_breaking_change_note_lines(note).join("\n    "),
            indoc! {"
                This breaking change note is deliberately long enough
                    to wrap across multiple lines while keeping continuation lines
                    indented.
            "}
            .trim_end()
        );
    }

    #[test]
    fn the_valid_commit_types_cover_conventional_commits() {
        for expected in [
            "build", "chore", "ci", "docs", "feat", "fix", "refactor", "style", "test",
        ] {
            let parsed = params(expected, "A change", "A body.");
            assert!(
                build_commit_message(&parsed).is_ok(),
                "`{expected}` is a valid type"
            );
        }
    }
}
