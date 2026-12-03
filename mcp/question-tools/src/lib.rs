//! The `ask_question` tool as its own MCP library: the tool by which
//! any workflow's agent asks the user questions.
//!
//! Not every agent offers a question tool of its own: `cursor-agent
//! acp` has none, `opencode acp` has one. This server fills the gap
//! with a tool modeled on opencode's `question` tool, so every
//! workflow — programming, explore, implement, verify, review,
//! specify and commit-fix — can gather the user's answers through the
//! same channel.
//!
//! The tool's call is translated into the ACP elicitation the
//! presentation already answers: the questions become a form's
//! properties, each followed by an optional `<name>_custom`
//! free-text alternative, and the presentation's question bar asks
//! the user through its steps. The accepted answers travel back over
//! the reply channel and leave as the tool's model-facing text; a
//! decline or cancellation leaves as the tool's error, so the agent
//! learns the user dismissed the questions instead of waiting.
//!
//! Several sessions can run at once — the delegated workflows run in
//! dedicated sessions — so each session serves its own server, and
//! the runner forwards its questions as that session's own elicitation
//! request.
//!
//! The server attaches to a session. [`serve`] starts it over
//! Streamable HTTP on an ephemeral loopback port.

mod http;

pub use http::RunningServer;

use acp::{
    CreateElicitationRequest, CreateElicitationResponse, ElicitationAction,
    ElicitationContentValue, ElicitationFormMode, ElicitationSchema, ElicitationSessionScope,
    EnumOption, MultiSelectPropertySchema, SessionId, StringPropertySchema,
};
use rmcp::handler::server::tool::ToolRouter;
use rmcp::handler::server::wrapper::Parameters;
use rmcp::model::{CallToolResult, ContentBlock, Implementation, ServerCapabilities, ServerConfig};
use rmcp::schemars::JsonSchema;
use rmcp::serde::Deserialize;
use rmcp::{ErrorData as McpError, ServerHandler, tool, tool_handler, tool_router};
use tokio::sync::{mpsc, oneshot};

/// The name of the server as declared to the agent.
pub const SERVER_NAME: &str = "question-tools";

/// The tool by which the agent asks the user questions.
pub const ASK_TOOL: &str = "ask_question";

/// The title the elicitation carries when several questions are asked
/// at once; a single question carries its own text.
const MULTIPLE_TITLE: &str = "Questions";

/// The free-text alternative's title: the question bar's extra
/// "type your own answer" entry.
const CUSTOM_TITLE: &str = "Other";

/// The free-text alternative's description.
const CUSTOM_DESCRIPTION: &str = "Type your own answer";

/// A question a session's agent asked, routed to the presentation.
///
/// The runner forwards it as the session's [`acp::AgentEvent::
/// QuestionRequested`]: the presentation answers over `reply`, and
/// the server turns the answer into the tool's result. If the reply
/// is dropped without an answer, the request is cancelled.
#[derive(Debug)]
pub struct Asked {
    /// The question, in the elicitation shape the presentation
    /// answers.
    pub request: CreateElicitationRequest,
    /// The channel the presentation's answer travels back through.
    pub reply: oneshot::Sender<CreateElicitationResponse>,
}

/// The `ask_question` server, serving one session.
#[derive(Clone)]
pub struct QuestionToolsServer {
    events: mpsc::Sender<Asked>,
    #[allow(
        dead_code,
        reason = "rmcp keeps the router in the struct; dispatch goes through the macro-generated handler"
    )]
    tool_router: ToolRouter<Self>,
}

impl QuestionToolsServer {
    /// Creates the server routing questions to `events`.
    #[must_use]
    pub fn new(events: mpsc::Sender<Asked>) -> Self {
        Self {
            events,
            tool_router: Self::tool_router(),
        }
    }
}

/// Serves the question tools over Streamable HTTP on an ephemeral
/// loopback port, reporting questions to `events`.
pub async fn serve(events: mpsc::Sender<Asked>) -> anyhow::Result<RunningServer> {
    http::serve(QuestionToolsServer::new(events)).await
}

/// The tools' wire parameter types.
///
/// The schemars `JsonSchema` derives build their schemas through
/// `serde_json::json`; that is generated code, not the hand-written
/// payloads the macro ban targets.
#[expect(
    clippy::disallowed_macros,
    reason = "the schemars JsonSchema derives in this module build their schemas through serde_json::json; this is generated, not hand-written"
)]
mod wire {
    use super::*;

    /// One selectable answer, in the shape opencode's question tool
    /// offers its options.
    #[derive(Clone, Debug, Deserialize, JsonSchema, Eq, PartialEq)]
    pub(crate) struct Choice {
        /// Display text, one to five words, concise.
        pub(crate) label: Label,
        /// The explanation of the choice, shown under the label.
        pub(crate) description: String,
    }

    /// An option's label: a non-empty, non-blank string.
    ///
    /// Validates itself on construction and on deserialization; the
    /// tool handler never re-checks.
    #[derive(Clone, Debug, Deserialize, JsonSchema, Eq, PartialEq)]
    #[serde(try_from = "String")]
    pub(crate) struct Label(String);

    impl Label {
        /// Creates the label from a non-empty, non-blank string.
        pub(crate) fn new(value: &str) -> Result<Self, LabelError> {
            let value = value.trim();
            if value.is_empty() {
                return Err(LabelError);
            }
            Ok(Self(value.to_owned()))
        }

        /// The label text.
        pub(crate) fn as_str(&self) -> &str {
            &self.0
        }
    }

    impl TryFrom<String> for Label {
        type Error = LabelError;

        fn try_from(value: String) -> Result<Self, Self::Error> {
            Self::new(&value)
        }
    }

    /// Why a string is not a [`Label`].
    #[derive(Debug, thiserror::Error)]
    #[error("`label` must be a non-empty string")]
    pub(crate) struct LabelError;

    /// One question the agent asks, in the shape opencode's question
    /// tool asks its questions.
    #[derive(Clone, Debug, Deserialize, JsonSchema, Eq, PartialEq)]
    pub(crate) struct Prompt {
        /// The complete question.
        pub(crate) question: Question,
        /// The very short label, at most about 30 characters.
        pub(crate) header: Header,
        /// The available choices; the free-text alternative is added
        /// automatically and needs no entry here.
        pub(crate) options: Vec<Choice>,
        /// Whether the user may pick more than one option.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        pub(crate) multiple: bool,
    }

    /// A question's text: a non-empty, non-blank string.
    ///
    /// Validates itself on construction and on deserialization; the
    /// tool handler never re-checks.
    #[derive(Clone, Debug, Deserialize, JsonSchema, Eq, PartialEq)]
    #[serde(try_from = "String")]
    pub(crate) struct Question(String);

    impl Question {
        /// Creates the question from a non-empty, non-blank string.
        pub(crate) fn new(value: &str) -> Result<Self, QuestionError> {
            let value = value.trim();
            if value.is_empty() {
                return Err(QuestionError);
            }
            Ok(Self(value.to_owned()))
        }

        /// The question text.
        pub(crate) fn as_str(&self) -> &str {
            &self.0
        }
    }

    impl TryFrom<String> for Question {
        type Error = QuestionError;

        fn try_from(value: String) -> Result<Self, Self::Error> {
            Self::new(&value)
        }
    }

    /// Why a string is not a [`Question`].
    #[derive(Debug, thiserror::Error)]
    #[error("`question` must be a non-empty string")]
    pub(crate) struct QuestionError;

    /// A question's short label: a non-empty, non-blank string.
    ///
    /// Validates itself on construction and on deserialization; the
    /// tool handler never re-checks.
    #[derive(Clone, Debug, Deserialize, JsonSchema, Eq, PartialEq)]
    #[serde(try_from = "String")]
    pub(crate) struct Header(String);

    impl Header {
        /// Creates the header from a non-empty, non-blank string.
        pub(crate) fn new(value: &str) -> Result<Self, HeaderError> {
            let value = value.trim();
            if value.is_empty() {
                return Err(HeaderError);
            }
            Ok(Self(value.to_owned()))
        }

        /// The header text.
        pub(crate) fn as_str(&self) -> &str {
            &self.0
        }
    }

    impl TryFrom<String> for Header {
        type Error = HeaderError;

        fn try_from(value: String) -> Result<Self, Self::Error> {
            Self::new(&value)
        }
    }

    /// Why a string is not a [`Header`].
    #[derive(Debug, thiserror::Error)]
    #[error("`header` must be a non-empty string")]
    pub(crate) struct HeaderError;

    /// The tool's input: at least one question.
    #[derive(Debug, Deserialize, JsonSchema)]
    pub(crate) struct AskParams {
        /// The questions to ask.
        pub(crate) questions: Questions,
    }

    /// The questions the agent asks: one or more.
    ///
    /// Validates itself on construction and on deserialization; the
    /// tool handler never re-checks.
    #[derive(Debug, Deserialize, JsonSchema)]
    #[serde(try_from = "Vec<Prompt>")]
    pub(crate) struct Questions(Vec<Prompt>);

    impl TryFrom<Vec<Prompt>> for Questions {
        type Error = QuestionsError;

        fn try_from(value: Vec<Prompt>) -> Result<Self, Self::Error> {
            if value.is_empty() {
                return Err(QuestionsError);
            }
            Ok(Self(value))
        }
    }

    /// Why a question list is not valid [`Questions`].
    #[derive(Debug, thiserror::Error)]
    #[error("`questions` must hold at least one question")]
    pub(crate) struct QuestionsError;

    impl Questions {
        /// The questions.
        pub(crate) fn as_slice(&self) -> &[Prompt] {
            &self.0
        }
    }
}
use wire::{AskParams, Prompt};

/// The answer the user gave: one entry per question, each holding the
/// picked labels — the labels the user typed themselves included.
#[derive(Debug, Eq, PartialEq)]
pub struct Answers(Vec<Vec<String>>);

impl Answers {
    /// The answers, one slice per question, in question order.
    #[must_use]
    pub fn as_slice(&self) -> &[Vec<String>] {
        &self.0
    }
}

/// The model-facing text of an accepted answer, in the shape
/// opencode's question tool answers with.
fn model_content(questions: &[Prompt], answers: &Answers) -> String {
    let formatted = questions
        .iter()
        .zip(answers.as_slice())
        .map(|(question, answer)| {
            let answer = if answer.is_empty() {
                "Unanswered".to_owned()
            } else {
                answer.join(", ")
            };
            format!("\"{}\"=\"{answer}\"", question.question.as_str())
        })
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "User has answered your questions: {formatted}. You can now continue with the user's answers in mind."
    )
}

/// The tool call's outcome: the accepted answers, or the dismissal
/// the user answered with.
fn outcome(
    questions: &[Prompt],
    response: CreateElicitationResponse,
) -> Result<CallToolResult, McpError> {
    match response.action {
        ElicitationAction::Accept(accept) => {
            let answers = answers_from(questions, accept.content.as_ref());
            Ok(CallToolResult::success(vec![ContentBlock::text(
                model_content(questions, &answers),
            )]))
        }
        // A decline and a cancellation both mean the user did not
        // answer: the tool fails, so the agent learns the questions
        // were dismissed instead of waiting on an answer nobody gives.
        _ => Ok(CallToolResult::error(vec![ContentBlock::text(
            "The user dismissed this question",
        )])),
    }
}

/// Distills the accepted content into the answers: question `i` is
/// answered by its `q<i>` property — a single label or the picked
/// labels — or, when the user typed their own, by its `q<i>_custom`
/// alternative; an untouched question holds no answer.
fn answers_from(
    questions: &[Prompt],
    content: Option<&std::collections::BTreeMap<String, ElicitationContentValue>>,
) -> Answers {
    let empty = std::collections::BTreeMap::new();
    let content = content.unwrap_or(&empty);
    let answers = questions
        .iter()
        .enumerate()
        .map(|(index, _)| {
            let property = format!("q{index}");
            match (
                content.get(&property),
                content.get(&format!("{property}_custom")),
            ) {
                (Some(ElicitationContentValue::String(label)), _) => vec![label.clone()],
                (Some(ElicitationContentValue::StringArray(labels)), _) => labels.clone(),
                (_, Some(ElicitationContentValue::String(label))) => vec![label.clone()],
                _ => Vec::new(),
            }
        })
        .collect();
    Answers(answers)
}

/// Turns the questions into the elicitation the presentation answers:
/// every question becomes a form property — a titled single-select, a
/// titled multi-select for `multiple` — each followed by its optional
/// free-text `<name>_custom` alternative, which the presentation's
/// question bar merges into one "or type your own answer" step.
fn elicitation(questions: &[Prompt]) -> CreateElicitationRequest {
    let scope = ElicitationSessionScope::new(SessionId::from("question-tools"));
    let mut schema = ElicitationSchema::new();
    for (index, question) in questions.iter().enumerate() {
        let property = format!("q{index}");
        if question.multiple {
            let multi = MultiSelectPropertySchema::titled(
                question
                    .options
                    .iter()
                    .map(|choice| {
                        EnumOption::new(choice.label.as_str(), choice.label.as_str())
                            .description(choice.description.clone())
                    })
                    .collect(),
            )
            .title(question.header.as_str())
            .description(question.question.as_str());
            schema = schema.property(
                property.clone(),
                acp::ElicitationPropertySchema::Array(multi),
                false,
            );
        } else {
            let single = StringPropertySchema::new()
                .title(question.header.as_str())
                .description(question.question.as_str())
                .one_of(Some(
                    question
                        .options
                        .iter()
                        .map(|choice| {
                            EnumOption::new(choice.label.as_str(), choice.label.as_str())
                                .description(choice.description.clone())
                        })
                        .collect(),
                ));
            schema = schema.property(
                property.clone(),
                acp::ElicitationPropertySchema::String(single),
                true,
            );
        }
        schema = schema.property(
            format!("{property}_custom"),
            acp::ElicitationPropertySchema::String(
                StringPropertySchema::new()
                    .title(CUSTOM_TITLE)
                    .description(CUSTOM_DESCRIPTION),
            ),
            false,
        );
    }
    let message = match questions {
        [one] => one.question.as_str().to_owned(),
        _ => MULTIPLE_TITLE.to_owned(),
    };
    CreateElicitationRequest::new(ElicitationFormMode::new(scope, schema), message)
}

#[tool_router]
impl QuestionToolsServer {
    #[tool(
        description = "Use this tool when you need to ask the user questions during execution. This allows you to: 1. Gather user preferences or requirements 2. Clarify ambiguous instructions 3. Get decisions on implementation choices as you work 4. Offer choices to the user about what direction to take. Usage notes: - A \"Type your own answer\" option is added automatically; don't include a separate option for free form answers - Set `multiple: true` to allow selecting more than one option - If you recommend a specific option, make that the first option in the list and add \"(Recommended)\" at the end of the label",
        annotations(
            title = "Ask Question",
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = false,
            open_world_hint = false
        )
    )]
    async fn ask_question(
        &self,
        Parameters(params): Parameters<AskParams>,
    ) -> Result<CallToolResult, McpError> {
        let questions = params.questions.as_slice().to_vec();
        let request = elicitation(&questions);
        let (reply, answer) = oneshot::channel();
        if self.events.send(Asked { request, reply }).await.is_err() {
            // The runner no longer observes this server: the question
            // can never reach the user. The agent sees the error
            // result but does not surface it — warn, so the lost
            // question is diagnosable from the log.
            tracing::warn!(
                "the question could not be delivered to the workflow \
                 runner; the agent's question is lost"
            );
            return Ok(CallToolResult::error(vec![ContentBlock::text(
                "the question could not be delivered to the user",
            )]));
        }
        match answer.await {
            Ok(response) => outcome(&questions, response),
            Err(_) => {
                // The runner dropped the answer: the agent waits for a
                // reply that never comes through this channel — warn,
                // so the cancelled question is diagnosable from the log.
                tracing::warn!(
                    "the runner dropped the question's answer; the question is cancelled"
                );
                Ok(CallToolResult::error(vec![ContentBlock::text(
                    "the question was cancelled",
                )]))
            }
        }
    }
}

#[tool_handler]
impl ServerHandler for QuestionToolsServer {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build()).with_server_info(
            Implementation::new(
                "kid-agentic-coding-question-tools",
                env!("CARGO_PKG_VERSION"),
            )
            .with_title("Question Tools"),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use acp::ElicitationAcceptAction;
    use wire::{AskParams, Choice, Header, Label, Question, Questions};

    fn question(multiple: bool) -> Prompt {
        Prompt {
            question: Question::new("Which storage?").expect("a valid question"),
            header: Header::new("Storage").expect("a valid header"),
            options: vec![
                Choice {
                    label: Label::new("SQLite").expect("a valid label"),
                    description: "embedded, no server".to_owned(),
                },
                Choice {
                    label: Label::new("Postgres").expect("a valid label"),
                    description: "a real server".to_owned(),
                },
            ],
            multiple,
        }
    }

    fn accept(content: Vec<(String, ElicitationContentValue)>) -> CreateElicitationResponse {
        CreateElicitationResponse::new(ElicitationAction::Accept(
            ElicitationAcceptAction::new().content(Some(content.into_iter().collect())),
        ))
    }

    #[test]
    fn the_wire_schema_rejects_an_empty_question_list() {
        // The wire format is written by hand on purpose: an empty
        // question list is invalid, so the typed struct cannot carry
        // it.
        #[expect(
            clippy::disallowed_macros,
            reason = "the malformed wire format is the subject under test"
        )]
        let error = serde_json::from_value::<AskParams>(serde_json::json!({ "questions": [] }))
            .expect_err("an empty question list is invalid");
        assert!(error.to_string().contains("at least one question"));
    }

    #[test]
    fn the_wire_schema_rejects_a_blank_label() {
        // The wire format is written by hand on purpose: a blank
        // label is invalid, so the typed struct cannot carry it.
        #[expect(
            clippy::disallowed_macros,
            reason = "the malformed wire format is the subject under test"
        )]
        let error = serde_json::from_value::<AskParams>(serde_json::json!({
            "questions": [{
                "question": "Which storage?",
                "header": "Storage",
                "options": [{ "label": "  ", "description": "blank" }]
            }]
        }))
        .expect_err("a blank label is invalid");
        assert!(error.to_string().contains("must be a non-empty string"));
    }

    #[test]
    fn a_single_question_becomes_a_one_step_form_with_its_custom_alternative() {
        let request = elicitation(&[question(false)]);

        assert_eq!(request.message, "Which storage?");
        let acp::ElicitationMode::Form(form) = request.mode else {
            panic!("the request is a form");
        };
        assert!(form.requested_schema.properties.contains_key("q0"));
        assert!(form.requested_schema.properties.contains_key("q0_custom"));
    }

    #[test]
    fn several_questions_carry_the_shared_title() {
        let request = elicitation(&[question(false), question(true)]);

        assert_eq!(request.message, MULTIPLE_TITLE);
        let acp::ElicitationMode::Form(form) = request.mode else {
            panic!("the request is a form");
        };
        assert!(form.requested_schema.properties.contains_key("q0"));
        assert!(form.requested_schema.properties.contains_key("q1_custom"));
    }

    #[test]
    fn an_accepted_answer_carries_the_labels() {
        let questions = vec![question(false), question(true)];
        let response = accept(vec![
            (
                "q0".to_owned(),
                ElicitationContentValue::String("SQLite".to_owned()),
            ),
            (
                "q1".to_owned(),
                ElicitationContentValue::StringArray(vec![
                    "SQLite".to_owned(),
                    "Postgres".to_owned(),
                ]),
            ),
        ]);

        let result = outcome(&questions, response).expect("the accept succeeds");

        assert!(!result.is_error.unwrap_or(true));
        let text = result
            .content
            .iter()
            .filter_map(|block| block.as_text())
            .map(|block| block.text.clone())
            .collect::<String>();
        assert_eq!(
            text,
            "User has answered your questions: \"Which storage?\"=\"SQLite\", \"Which storage?\"=\"SQLite, Postgres\". You can now continue with the user's answers in mind."
        );
    }

    #[test]
    fn a_typed_answer_answers_through_the_custom_alternative() {
        let questions = vec![question(false)];
        let response = accept(vec![(
            "q0_custom".to_owned(),
            ElicitationContentValue::String("a file per table".to_owned()),
        )]);

        let answers = answers_from(&questions, accept_content(&response));

        assert_eq!(answers.as_slice(), &[vec!["a file per table".to_owned()]]);
    }

    #[test]
    fn an_untouched_question_holds_no_answer() {
        let questions = vec![question(false), question(true)];
        let response = accept(vec![(
            "q0".to_owned(),
            ElicitationContentValue::String("Postgres".to_owned()),
        )]);

        let answers = answers_from(&questions, accept_content(&response));

        assert_eq!(
            answers.as_slice(),
            &[vec!["Postgres".to_owned()], Vec::new()]
        );
        let result = outcome(&questions, response).expect("the accept succeeds");
        let text = result
            .content
            .iter()
            .filter_map(|block| block.as_text())
            .map(|block| block.text.clone())
            .collect::<String>();
        assert!(text.contains("\"Unanswered\""));
    }

    #[test]
    fn a_decline_fails_the_tool() {
        let response = CreateElicitationResponse::new(ElicitationAction::Decline);

        let result = outcome(&[question(false)], response).expect("the decline succeeds");

        assert!(result.is_error.unwrap_or(false));
        let text = result
            .content
            .iter()
            .filter_map(|block| block.as_text())
            .map(|block| block.text.clone())
            .collect::<String>();
        assert_eq!(text, "The user dismissed this question");
    }

    #[test]
    fn a_cancellation_fails_the_tool_like_a_decline() {
        let response = CreateElicitationResponse::new(ElicitationAction::Cancel);

        let result = outcome(&[question(false)], response).expect("the cancel succeeds");

        assert!(result.is_error.unwrap_or(false));
    }

    #[tokio::test]
    async fn the_asked_question_reaches_the_channel_and_the_answer_the_tool() {
        let (events, mut receiver) = mpsc::channel::<Asked>(8);
        let server = QuestionToolsServer::new(events);
        let call = tokio::spawn(async move {
            let params = valid_params();
            server.ask_question(Parameters(params)).await
        });

        let asked = receiver.recv().await.expect("the question was asked");
        let _ = asked.reply.send(accept(vec![(
            "q0".to_owned(),
            ElicitationContentValue::String("SQLite".to_owned()),
        )]));
        let result = call.await.expect("the call finishes").expect("a result");
        assert!(!result.is_error.unwrap_or(true));
        let text = result
            .content
            .iter()
            .filter_map(|block| block.as_text())
            .map(|block| block.text.clone())
            .collect::<String>();
        assert!(text.contains("\"Which storage?\"=\"SQLite\""));
    }

    #[test]
    fn server_and_tool_names_are_stable_for_the_agent() {
        assert_eq!(SERVER_NAME, "question-tools");
        assert_eq!(ASK_TOOL, "ask_question");
    }

    fn accept_content(
        response: &CreateElicitationResponse,
    ) -> Option<&std::collections::BTreeMap<String, ElicitationContentValue>> {
        let acp::ElicitationAction::Accept(accept) = &response.action else {
            panic!("the answer is an accept");
        };
        accept.content.as_ref()
    }

    /// The tool's input for the storage question, built from typed
    /// structs: a valid payload is a compile-checked shape, not
    /// hand-written JSON.
    fn valid_params() -> AskParams {
        AskParams {
            questions: Questions::try_from(vec![question(false)]).expect("valid questions"),
        }
    }

    #[test]
    fn the_questions_newtype_reads_back_its_questions() {
        let questions = Questions::try_from(vec![question(false)]).expect("valid questions");
        assert_eq!(questions.as_slice().len(), 1);
        assert!(Questions::try_from(Vec::new()).is_err());
    }

    #[tokio::test]
    async fn a_dropped_reply_fails_the_tool() {
        let (events, mut receiver) = mpsc::channel::<Asked>(8);
        let server = QuestionToolsServer::new(events);
        let call = tokio::spawn(async move {
            let params = valid_params();
            server.ask_question(Parameters(params)).await
        });

        let asked = receiver.recv().await.expect("the question was asked");
        // The reply channel closes without an answer: the tool fails
        // instead of succeeding on nothing.
        drop(asked.reply);

        let result = call.await.expect("the call finishes").expect("a result");
        assert!(result.is_error.unwrap_or(false));
    }
}
