//! The agent's question waiting for the user's answer.
//!
//! An elicitation the adapter forwards becomes a [`PendingQuestion`]:
//! its form schema is distilled into the steps the user answers one by
//! one — an options pick, a typed answer, or a multi-select — the keys
//! the user presses turn into the protocol's answer, and the answers
//! travel back to the agent over the event's reply channel in one
//! accept. A question whose shape the viewer cannot answer yet — an
//! unknown property type or an unknown mode — is shown and answered
//! with a decline, so the agent's turn never hangs.

use std::collections::{BTreeMap, HashSet};

use kid_agentic_coding_acp::{
    CreateElicitationRequest, CreateElicitationResponse, ElicitationAcceptAction,
    ElicitationAction, ElicitationContentValue, ElicitationMode, ElicitationPropertySchema,
};
use ratatui::crossterm::event::{KeyCode, KeyEvent};
use ratatui_textarea::TextArea;
use tokio::sync::oneshot;

use super::widgets::question_bar::{BarRow, MULTI_TYPING_HINT, TEXT_HINT, TYPING_HINT, URL_HINT};

/// How many option rows the answer bar shows at most; longer lists
/// show a window around the highlighted option.
const OPTION_WINDOW: usize = 8;

/// The indices of a window of `size` options around `center`, clamped
/// to `total`.
fn window_around(total: usize, center: usize, size: usize) -> impl Iterator<Item = usize> {
    let size = size.min(total.max(1));
    let start = center
        .saturating_sub(size / 2)
        .min(total.saturating_sub(size));
    (start..total).take(size)
}

/// The keys a pending question handles, when the key is not one the
/// viewer handles around it.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum QuestionKey {
    /// The question stays open.
    Pending,
    /// One step of a multi-step question was answered; the question
    /// stays open for the next step. The text is what the transcript
    /// records.
    StepAnswered(String),
    /// The question was answered; the text is what the transcript
    /// records.
    Answered(String),
    /// The user declined the question.
    Declined,
}

/// How a typed answer is validated before it is sent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Numeric {
    /// The answer must parse as a whole number.
    Whole,
    /// The answer must parse as a number, whole or fractional.
    Decimal,
}

/// What one step made of the key press.
enum Outcome {
    /// The step stays open.
    Pending,
    /// The step was skipped: the optional property takes no value.
    Skip,
    /// The step was answered: the property, the value it takes, and
    /// the text the transcript records.
    Answer {
        property: String,
        value: ElicitationContentValue,
        text: String,
    },
}

/// A property's title and description, as the schema gives them: the
/// title is the question, the description the muted detail after it.
#[derive(Debug, Clone, Default)]
struct Heading {
    title: Option<String>,
    description: Option<String>,
}

impl Heading {
    /// Takes the schema's title and description.
    fn of_schema(title: &Option<String>, description: &Option<String>) -> Self {
        Self {
            title: title.clone(),
            description: description.clone(),
        }
    }
}

/// One form property the user answers in its own step.
enum Step {
    /// The user picks one option from a list.
    Options {
        property: String,
        /// The property's title and description.
        heading: Heading,
        /// The `(value, title, description)` triples in display order.
        options: Vec<(ElicitationContentValue, String, Option<String>)>,
        selected: usize,
    },
    /// The user types the answer into the prompt input.
    Text {
        property: String,
        /// The property's title and description.
        heading: Heading,
        numeric: Option<Numeric>,
        /// The schema requires the property: an empty answer cannot
        /// skip the step.
        required: bool,
    },
    /// The user toggles the options to pick and confirms.
    MultiSelect {
        property: String,
        /// The property's title and description.
        heading: Heading,
        /// The `(value, title, description)` triples in display order.
        options: Vec<(String, String, Option<String>)>,
        highlighted: usize,
        picked: HashSet<usize>,
        min_items: u64,
        max_items: Option<u64>,
    },
    /// The user picks an option or types their own answer: an options
    /// property paired with its optional free-text alternative, the
    /// agent's `<name>` + `<name>_custom` pattern. One answer either
    /// way. The custom alternative is the list's extra entry; only
    /// confirming it opens the input.
    ChoiceOrCustom {
        property: String,
        /// The free-text alternative's property name.
        custom: String,
        /// The property's title and description.
        heading: Heading,
        /// The custom alternative's title and description.
        custom_heading: Heading,
        /// The `(value, title, description)` triples in display order.
        options: Vec<(ElicitationContentValue, String, Option<String>)>,
        /// The highlighted entry; `options.len()` is the custom one.
        selected: usize,
        /// The custom entry is confirmed: the input is open for
        /// typing.
        custom_open: bool,
    },
    /// The user toggles picks and may add their own answer: a
    /// multi-select property paired with its optional free-text
    /// `<name>_custom` alternative, which the agent appends to the
    /// picks. The custom alternative is the list's extra entry; only
    /// confirming it opens the input.
    MultiSelectOrCustom {
        property: String,
        /// The free-text alternative's property name.
        custom: String,
        /// The property's title and description.
        heading: Heading,
        /// The custom alternative's title and description.
        custom_heading: Heading,
        /// The `(value, title, description)` triples in display order.
        options: Vec<(String, String, Option<String>)>,
        /// The highlighted entry; `options.len()` is the custom one.
        highlighted: usize,
        picked: HashSet<usize>,
        min_items: u64,
        max_items: Option<u64>,
        /// The custom entry is confirmed: the input is open for
        /// typing.
        custom_open: bool,
    },
}

impl Step {
    /// Handles the key press against the step.
    fn handle(&mut self, key: KeyEvent, textarea: &mut TextArea<'static>) -> Outcome {
        match self {
            Step::Options {
                property,
                options,
                selected,
                ..
            } => Self::handle_options(key, property, options, selected),
            Step::Text {
                property,
                heading,
                numeric,
                required,
            } => Self::handle_text(
                key,
                property,
                heading.title.as_deref().unwrap_or(property),
                *numeric,
                *required,
                textarea,
            ),
            Step::MultiSelect {
                property,
                options,
                highlighted,
                picked,
                min_items,
                max_items,
                ..
            } => Self::handle_multi_select(
                key,
                property,
                options,
                highlighted,
                picked,
                *min_items,
                *max_items,
            ),
            Step::ChoiceOrCustom {
                property,
                custom,
                custom_heading,
                options,
                selected,
                custom_open,
                ..
            } => Self::handle_choice_or_custom(
                key,
                property,
                custom,
                custom_heading,
                options,
                selected,
                custom_open,
                textarea,
            ),
            Step::MultiSelectOrCustom {
                property,
                custom,
                options,
                highlighted,
                picked,
                custom_open,
                min_items,
                max_items,
                ..
            } => Self::handle_multi_select_or_custom(
                key,
                property,
                custom,
                options,
                highlighted,
                picked,
                custom_open,
                *min_items,
                *max_items,
                textarea,
            ),
        }
    }

    /// Handles the key press against a choice-or-custom step.
    ///
    /// The custom alternative is the list's extra entry: only
    /// selecting it opens the input, so typing never hijacks the
    /// choice. Enter on an unselected input answers the highlighted
    /// option; Enter on the selected custom entry with text sends it.
    #[allow(
        clippy::too_many_arguments,
        reason = "the step's fields are the handler's state"
    )]
    fn handle_choice_or_custom(
        key: KeyEvent,
        property: &str,
        custom: &str,
        _custom_heading: &Heading,
        options: &[(ElicitationContentValue, String, Option<String>)],
        selected: &mut usize,
        custom_open: &mut bool,
        textarea: &mut TextArea<'static>,
    ) -> Outcome {
        let custom_index = options.len();
        let active = *custom_open && *selected == custom_index;
        match key.code {
            KeyCode::Up => {
                *selected = selected
                    .saturating_add(custom_index)
                    .rem_euclid(custom_index.saturating_add(1));
                *custom_open = *selected == custom_index && *custom_open;
                Outcome::Pending
            }
            KeyCode::Down => {
                *selected = selected
                    .saturating_add(1)
                    .rem_euclid(custom_index.saturating_add(1));
                *custom_open = *selected == custom_index && *custom_open;
                Outcome::Pending
            }
            KeyCode::Char(digit) if digit.is_ascii_digit() && !active => {
                let index = digit.to_digit(10).expect("an ascii digit") as usize;
                if index == 0 {
                    return Outcome::Pending;
                }
                let index = index.saturating_sub(1);
                // The digits only move the highlight; Enter answers —
                // a stray digit must not commit an answer by itself.
                if index <= custom_index {
                    *selected = index;
                    *custom_open = false;
                }
                Outcome::Pending
            }
            KeyCode::Enter if active => {
                let text = textarea.lines().join("\n").trim().to_owned();
                if text.is_empty() {
                    return Outcome::Pending;
                }
                textarea.select_all();
                textarea.cut();
                Outcome::Answer {
                    property: custom.to_owned(),
                    value: ElicitationContentValue::String(text.clone()),
                    text,
                }
            }
            KeyCode::Enter => {
                if *selected == custom_index {
                    // Confirming the custom entry opens the input.
                    *custom_open = true;
                    return Outcome::Pending;
                }
                let Some((value, title, _)) = options.get(*selected) else {
                    return Outcome::Pending;
                };
                Outcome::Answer {
                    property: property.to_owned(),
                    value: value.clone(),
                    text: title.clone(),
                }
            }
            _ if active => {
                textarea.input(key);
                Outcome::Pending
            }
            _ => Outcome::Pending,
        }
    }

    /// Handles the key press against an options step.
    ///
    /// The digits only move the highlight; Enter answers it — a stray
    /// digit must not commit an answer by itself.
    fn handle_options(
        key: KeyEvent,
        property: &str,
        options: &[(ElicitationContentValue, String, Option<String>)],
        selected: &mut usize,
    ) -> Outcome {
        match key.code {
            KeyCode::Up if !options.is_empty() => {
                *selected = selected
                    .saturating_add(options.len())
                    .saturating_sub(1)
                    .rem_euclid(options.len());
                Outcome::Pending
            }
            KeyCode::Down if !options.is_empty() => {
                *selected = selected.saturating_add(1).rem_euclid(options.len());
                Outcome::Pending
            }
            KeyCode::Char(digit) if digit.is_ascii_digit() && !options.is_empty() => {
                let index = digit.to_digit(10).expect("an ascii digit") as usize;
                if index == 0 {
                    return Outcome::Pending;
                }
                let index = index.saturating_sub(1);
                if index < options.len() {
                    *selected = index;
                }
                Outcome::Pending
            }
            KeyCode::Enter if !options.is_empty() => {
                Self::answer_options(property, options, *selected)
            }
            _ => Outcome::Pending,
        }
    }

    /// Answers the highlighted option.
    fn answer_options(
        property: &str,
        options: &[(ElicitationContentValue, String, Option<String>)],
        selected: usize,
    ) -> Outcome {
        let Some((value, title, _)) = options.get(selected) else {
            return Outcome::Pending;
        };
        Outcome::Answer {
            property: property.to_owned(),
            value: value.clone(),
            text: title.clone(),
        }
    }

    /// Handles the key press against a typed-answer step.
    fn handle_text(
        key: KeyEvent,
        property: &str,
        label: &str,
        numeric: Option<Numeric>,
        required: bool,
        textarea: &mut TextArea<'static>,
    ) -> Outcome {
        match key.code {
            KeyCode::Enter => {
                let text = textarea.lines().join("\n");
                if text.trim().is_empty() {
                    // An optional property skips on an empty answer; a
                    // required one keeps the step open.
                    return if required {
                        Outcome::Pending
                    } else {
                        Outcome::Skip
                    };
                }
                let Some(value) = numeric_value(&text, numeric) else {
                    // A number that does not parse: the answer stays open.
                    return Outcome::Pending;
                };
                textarea.select_all();
                textarea.cut();
                Outcome::Answer {
                    property: property.to_owned(),
                    value,
                    text: format!("{label}: {}", text.trim()),
                }
            }
            _ => {
                textarea.input(key);
                Outcome::Pending
            }
        }
    }

    /// Handles the key press against a multi-select step.
    fn handle_multi_select(
        key: KeyEvent,
        property: &str,
        options: &[(String, String, Option<String>)],
        highlighted: &mut usize,
        picked: &mut HashSet<usize>,
        min_items: u64,
        max_items: Option<u64>,
    ) -> Outcome {
        match key.code {
            KeyCode::Up if !options.is_empty() => {
                *highlighted = highlighted
                    .saturating_add(options.len())
                    .saturating_sub(1)
                    .rem_euclid(options.len());
                Outcome::Pending
            }
            KeyCode::Down if !options.is_empty() => {
                *highlighted = highlighted.saturating_add(1).rem_euclid(options.len());
                Outcome::Pending
            }
            KeyCode::Char(' ') => {
                if !options.is_empty() && *highlighted < options.len() {
                    Self::toggle(picked, *highlighted, max_items);
                }
                Outcome::Pending
            }
            KeyCode::Char(digit) if digit.is_ascii_digit() && !options.is_empty() => {
                let index = digit.to_digit(10).expect("an ascii digit") as usize;
                if index == 0 {
                    return Outcome::Pending;
                }
                let index = index.saturating_sub(1);
                if index < options.len() {
                    *highlighted = index;
                    Self::toggle(picked, index, max_items);
                }
                Outcome::Pending
            }
            KeyCode::Enter => {
                if (picked.len() as u64) < min_items {
                    return Outcome::Pending;
                }
                // An empty pick of an unbounded multi-select skips the
                // optional property.
                if picked.is_empty() {
                    return Outcome::Skip;
                }
                let mut indices: Vec<usize> = picked.iter().copied().collect();
                indices.sort_unstable();
                let values = indices
                    .iter()
                    .filter_map(|&index| options.get(index).map(|(value, _, _)| value.clone()))
                    .collect();
                let titles = indices
                    .iter()
                    .filter_map(|&index| options.get(index).map(|(_, title, _)| title.clone()))
                    .collect::<Vec<_>>()
                    .join(", ");
                let answer = if titles.is_empty() {
                    "nothing".to_owned()
                } else {
                    titles
                };
                Outcome::Answer {
                    property: property.to_owned(),
                    value: ElicitationContentValue::StringArray(values),
                    text: answer,
                }
            }
            _ => Outcome::Pending,
        }
    }

    /// Toggles the option at `index` in `picked`, respecting `max_items`.
    fn toggle(picked: &mut HashSet<usize>, index: usize, max_items: Option<u64>) {
        if !picked.remove(&index) {
            let over_max = max_items.is_some_and(|max| picked.len() >= max as usize);
            if !over_max {
                picked.insert(index);
            }
        }
    }

    /// Handles the key press against a multi-select-or-custom step.
    ///
    /// The custom alternative is the list's extra entry: only
    /// highlighting it opens the input, so typing never hijacks the
    /// toggling. Enter sends the picks — with the typed answer
    /// appended, the way the agent merges a custom answer into the
    /// selection.
    #[allow(
        clippy::too_many_arguments,
        reason = "the step's fields are the handler's state"
    )]
    fn handle_multi_select_or_custom(
        key: KeyEvent,
        property: &str,
        _custom: &str,
        options: &[(String, String, Option<String>)],
        highlighted: &mut usize,
        picked: &mut HashSet<usize>,
        custom_open: &mut bool,
        min_items: u64,
        max_items: Option<u64>,
        textarea: &mut TextArea<'static>,
    ) -> Outcome {
        let custom_index = options.len();
        let active = *custom_open && *highlighted == custom_index;
        match key.code {
            KeyCode::Up => {
                *highlighted = highlighted
                    .saturating_add(custom_index)
                    .rem_euclid(custom_index.saturating_add(1));
                *custom_open = *highlighted == custom_index && *custom_open;
                Outcome::Pending
            }
            KeyCode::Down => {
                *highlighted = highlighted
                    .saturating_add(1)
                    .rem_euclid(custom_index.saturating_add(1));
                *custom_open = *highlighted == custom_index && *custom_open;
                Outcome::Pending
            }
            KeyCode::Char(' ') if !active => {
                if *highlighted < options.len() {
                    Self::toggle(picked, *highlighted, max_items);
                }
                Outcome::Pending
            }
            KeyCode::Char(digit) if digit.is_ascii_digit() && !active => {
                let index = digit.to_digit(10).expect("an ascii digit") as usize;
                if index == 0 {
                    return Outcome::Pending;
                }
                let index = index.saturating_sub(1);
                if index < options.len() {
                    *highlighted = index;
                    Self::toggle(picked, index, max_items);
                } else if index == custom_index {
                    // The custom entry takes the next free digit; only
                    // Enter opens its input.
                    *highlighted = custom_index;
                    *custom_open = false;
                }
                Outcome::Pending
            }
            KeyCode::Enter if active => {
                let text = textarea.lines().join("\n").trim().to_owned();
                if text.is_empty() {
                    return Outcome::Pending;
                }
                let picks = {
                    let mut indices: Vec<usize> = picked.iter().copied().collect();
                    indices.sort_unstable();
                    indices
                };
                // The agent appends the custom answer to the picks.
                let count = picks.len().saturating_add(1) as u64;
                if count < min_items {
                    return Outcome::Pending;
                }
                let over_max = max_items.is_some_and(|max| count > max);
                if over_max {
                    return Outcome::Pending;
                }
                textarea.select_all();
                textarea.cut();
                let mut values = picks
                    .iter()
                    .filter_map(|&index| options.get(index).map(|(value, _, _)| value.clone()))
                    .collect::<Vec<_>>();
                values.push(text.clone());
                let mut titles = picks
                    .iter()
                    .filter_map(|&index| options.get(index).map(|(_, title, _)| title.clone()))
                    .collect::<Vec<_>>();
                titles.push(text);
                let answer = titles.join(", ");
                Outcome::Answer {
                    property: property.to_owned(),
                    value: ElicitationContentValue::StringArray(values),
                    text: answer,
                }
            }
            KeyCode::Enter => {
                if *highlighted == custom_index {
                    // Confirming the custom entry opens the input.
                    *custom_open = true;
                    return Outcome::Pending;
                }
                if (picked.len() as u64) < min_items {
                    return Outcome::Pending;
                }
                if picked.is_empty() {
                    return Outcome::Skip;
                }
                let mut indices: Vec<usize> = picked.iter().copied().collect();
                indices.sort_unstable();
                let values = indices
                    .iter()
                    .filter_map(|&index| options.get(index).map(|(value, _, _)| value.clone()))
                    .collect();
                let answer = indices
                    .iter()
                    .filter_map(|&index| options.get(index).map(|(_, title, _)| title.clone()))
                    .collect::<Vec<_>>()
                    .join(", ");
                Outcome::Answer {
                    property: property.to_owned(),
                    value: ElicitationContentValue::StringArray(values),
                    text: answer,
                }
            }
            _ if active => {
                textarea.input(key);
                Outcome::Pending
            }
            _ => Outcome::Pending,
        }
    }
}

/// The property type's name, for the unsupported detail.
fn type_name(schema: &ElicitationPropertySchema) -> &'static str {
    match schema {
        ElicitationPropertySchema::String(_) => "string",
        ElicitationPropertySchema::Number(_) => "number",
        ElicitationPropertySchema::Integer(_) => "integer",
        ElicitationPropertySchema::Boolean(_) => "boolean",
        ElicitationPropertySchema::Array(_) => "array",
        _ => "custom",
    }
}

/// The digit range's text: `1-N` while the digits reach every entry,
/// `1-9` beyond, `1` for a single entry.
fn digit_range(entries: usize) -> String {
    match entries {
        0 | 1 => "1".to_owned(),
        2..=9 => format!("1-{entries}"),
        _ => "1-9".to_owned(),
    }
}

/// The hint of a pick-one step: the digit range fits the entries.
fn select_hint(entries: usize) -> String {
    format!(
        " {} select · Enter answers · Esc declines",
        digit_range(entries)
    )
}

/// The hint of a pick-one-or-own-answer step: the last entry opens
/// the typed answer.
fn choice_hint(entries: usize) -> String {
    format!(
        " {} select · Enter answers · the last entry opens your own answer · Esc declines",
        digit_range(entries)
    )
}

/// The hint of a toggle-many step: the digit range fits the entries.
fn toggle_hint(entries: usize) -> String {
    format!(
        " ↑/↓ move · Space or {} toggle · Enter confirms · Esc declines",
        digit_range(entries)
    )
}

/// The hint of a toggle-many-or-own-answer step: the last entry adds
/// the typed answer.
fn toggle_custom_hint(entries: usize) -> String {
    format!(
        " ↑/↓ move · Space or {} toggle · the last entry adds your own · Enter confirms · Esc declines",
        digit_range(entries)
    )
}

/// Merges an options step followed by its free-text `<name>_custom`
/// alternative into one choice-or-custom step. The agent asks "pick
/// one of these, or type your own" as such a pair; presenting it as
/// two steps would force an answer to both.
fn merge_custom_alternatives(steps: Vec<Step>) -> Vec<Step> {
    let mut merged: Vec<Step> = Vec::with_capacity(steps.len());
    let mut pending: Option<Step> = None;
    for step in steps {
        match (pending.take(), step) {
            (None, step) => pending = Some(step),
            (
                Some(Step::Options {
                    property,
                    heading,
                    options,
                    selected,
                }),
                tail,
            ) => match tail {
                Step::Text {
                    property: custom,
                    heading: custom_heading,
                    numeric: None,
                    required: false,
                } if custom == format!("{property}_custom") => {
                    merged.push(Step::ChoiceOrCustom {
                        property,
                        custom,
                        heading,
                        custom_heading,
                        options,
                        selected,
                        custom_open: false,
                    });
                }
                tail => {
                    merged.push(Step::Options {
                        property,
                        heading,
                        options,
                        selected,
                    });
                    pending = Some(tail);
                }
            },
            (
                Some(Step::MultiSelect {
                    property,
                    heading,
                    options,
                    highlighted,
                    picked,
                    min_items,
                    max_items,
                }),
                tail,
            ) => match tail {
                Step::Text {
                    property: custom,
                    heading: custom_heading,
                    numeric: None,
                    required: false,
                } if custom == format!("{property}_custom") => {
                    merged.push(Step::MultiSelectOrCustom {
                        property,
                        custom,
                        heading,
                        custom_heading,
                        options,
                        highlighted,
                        picked,
                        min_items,
                        max_items,
                        custom_open: false,
                    });
                }
                tail => {
                    merged.push(Step::MultiSelect {
                        property,
                        heading,
                        options,
                        highlighted,
                        picked,
                        min_items,
                        max_items,
                    });
                    pending = Some(tail);
                }
            },
            (Some(earlier), tail) => {
                merged.push(earlier);
                pending = Some(tail);
            }
        }
    }
    if let Some(step) = pending {
        merged.push(step);
    }
    merged
}

/// The content value for a typed answer, parsed when the property
/// wants a number; `None` marks an answer that does not parse.
fn numeric_value(text: &str, numeric: Option<Numeric>) -> Option<ElicitationContentValue> {
    match numeric {
        Some(Numeric::Whole) => text
            .trim()
            .parse::<i64>()
            .ok()
            .map(ElicitationContentValue::from),
        Some(Numeric::Decimal) => text
            .trim()
            .parse::<f64>()
            .ok()
            .filter(|value| value.is_finite())
            .map(ElicitationContentValue::from),
        None => Some(ElicitationContentValue::String(text.to_owned())),
    }
}

/// The agent's question, waiting for the user's answer.
pub(crate) struct PendingQuestion {
    /// What the agent wants to know, as sent.
    message: String,
    /// The tool call the question belongs to, when the scope ties it
    /// to one: the transcript highlights that call while the question
    /// waits.
    tool_call_id: Option<String>,
    /// The URL the user is directed to, for a URL-mode question.
    url: Option<String>,
    /// The form's properties, one answered step each, in schema order.
    steps: Vec<Step>,
    /// The step the user is answering.
    step: usize,
    /// The answers gathered so far, by property name.
    answers: BTreeMap<String, ElicitationContentValue>,
    /// The channel the answer travels back to the agent through.
    reply: Option<oneshot::Sender<CreateElicitationResponse>>,
}

impl PendingQuestion {
    /// Distills `request` into the question the user answers.
    ///
    /// `Err(unsupported)` marks a question whose shape the viewer
    /// cannot answer yet — an unknown property type or an unknown
    /// mode: the viewer shows it and answers it with
    /// [`Unsupported::decline`], so the agent's turn ends instead of
    /// hanging on an answer nobody can give.
    pub(crate) fn from_request(
        request: CreateElicitationRequest,
        reply: oneshot::Sender<CreateElicitationResponse>,
    ) -> Result<PendingQuestion, Unsupported> {
        let message = request.message.clone();
        // The scope ties the question to a tool call; the transcript
        // highlights that call while the question waits.
        let tool_call_id = match request.mode.scope() {
            kid_agentic_coding_acp::ElicitationScope::Session(scope) => {
                scope.tool_call_id.as_ref().map(|id| id.to_string())
            }
            _ => None,
        };
        match request.mode {
            ElicitationMode::Form(form) => {
                let mut steps = Vec::new();
                let mut unsupported = Vec::new();
                let form_required = form.requested_schema.required.clone().unwrap_or_default();
                for (name, schema) in form.requested_schema.properties {
                    let required = form_required.contains(&name);
                    match schema {
                        ElicitationPropertySchema::String(property) => {
                            let heading =
                                Heading::of_schema(&property.title, &property.description);
                            if let Some(one_of) = property.one_of {
                                let options = one_of
                                    .into_iter()
                                    .map(|option| {
                                        (
                                            ElicitationContentValue::String(option.value),
                                            option.title,
                                            option.description,
                                        )
                                    })
                                    .collect();
                                steps.push(Step::Options {
                                    property: name,
                                    heading,
                                    options,
                                    selected: 0,
                                });
                            } else if let Some(values) = property.enum_values {
                                let options = values
                                    .into_iter()
                                    .map(|value| {
                                        let title = value.clone();
                                        (ElicitationContentValue::String(value), title, None)
                                    })
                                    .collect();
                                steps.push(Step::Options {
                                    property: name,
                                    heading,
                                    options,
                                    selected: 0,
                                });
                            } else {
                                steps.push(Step::Text {
                                    property: name,
                                    heading,
                                    numeric: None,
                                    required,
                                });
                            }
                        }
                        ElicitationPropertySchema::Boolean(_) => {
                            steps.push(Step::Options {
                                property: name,
                                heading: Heading::default(),
                                options: vec![
                                    (
                                        ElicitationContentValue::Boolean(true),
                                        "Yes".to_owned(),
                                        None,
                                    ),
                                    (
                                        ElicitationContentValue::Boolean(false),
                                        "No".to_owned(),
                                        None,
                                    ),
                                ],
                                selected: 0,
                            });
                        }
                        ElicitationPropertySchema::Integer(property) => {
                            steps.push(Step::Text {
                                property: name,
                                heading: Heading::of_schema(&property.title, &property.description),
                                numeric: Some(Numeric::Whole),
                                required,
                            });
                        }
                        ElicitationPropertySchema::Number(property) => {
                            steps.push(Step::Text {
                                property: name,
                                heading: Heading::of_schema(&property.title, &property.description),
                                numeric: Some(Numeric::Decimal),
                                required,
                            });
                        }
                        ElicitationPropertySchema::Array(multi) => {
                            let (options, unsupported_items) = match multi.items {
                                kid_agentic_coding_acp::MultiSelectItems::String(items) => (
                                    items
                                        .values
                                        .iter()
                                        .map(|value| (value.clone(), value.clone(), None))
                                        .collect(),
                                    None,
                                ),
                                kid_agentic_coding_acp::MultiSelectItems::Titled(items) => (
                                    items
                                        .options
                                        .iter()
                                        .map(|option| {
                                            (
                                                option.value.clone(),
                                                option.title.clone(),
                                                option.description.clone(),
                                            )
                                        })
                                        .collect(),
                                    None,
                                ),
                                _ => (
                                    Vec::new(),
                                    Some("unknown multi-select item type".to_owned()),
                                ),
                            };
                            match unsupported_items {
                                Some(detail) => unsupported.push(format!("{name}: {detail}")),
                                None => steps.push(Step::MultiSelect {
                                    property: name,
                                    heading: Heading::of_schema(&multi.title, &multi.description),
                                    options,
                                    highlighted: 0,
                                    picked: HashSet::new(),
                                    min_items: multi.min_items.unwrap_or(0),
                                    max_items: multi.max_items,
                                }),
                            }
                        }
                        // A property type the viewer does not render yet.
                        other => unsupported.push(format!("{}: {}", name, type_name(&other))),
                    }
                }
                if !unsupported.is_empty() {
                    return Err(Unsupported::new(message, unsupported.join(", "), reply));
                }
                // An options property followed by its optional
                // free-text `<name>_custom` is one question with an
                // "or type your own answer" alternative, not two
                // steps: the pair merges into one choice-or-custom
                // step.
                let steps = merge_custom_alternatives(steps);
                Ok(Self {
                    message,
                    tool_call_id,
                    url: None,
                    steps,
                    step: 0,
                    answers: BTreeMap::new(),
                    reply: Some(reply),
                })
            }
            ElicitationMode::Url(url) => Ok(Self {
                message,
                tool_call_id,
                url: Some(url.url),
                steps: Vec::new(),
                step: 0,
                answers: BTreeMap::new(),
                reply: Some(reply),
            }),
            // An unknown mode, present or future: the protocol marks
            // the enum non-exhaustive.
            _ => Err(Unsupported::new(message, "unknown mode".to_owned(), reply)),
        }
    }

    /// What the agent wants to know.
    #[cfg(test)]
    pub(crate) fn message(&self) -> &str {
        &self.message
    }

    /// The tool call the question belongs to, when the scope ties it
    /// to one.
    pub(crate) fn tool_call_id(&self) -> Option<&str> {
        self.tool_call_id.as_deref()
    }

    /// The URL the user is directed to, if the question has one.
    #[cfg(test)]
    pub(crate) fn url(&self) -> Option<&str> {
        self.url.as_deref()
    }

    /// Whether the current step's answer is typed into the prompt
    /// input: a typed step always, a custom alternative only once its
    /// entry is confirmed.
    pub(crate) fn is_free_text(&self) -> bool {
        match self.steps.get(self.step) {
            Some(Step::Text { .. }) => true,
            Some(Step::ChoiceOrCustom { custom_open, .. })
            | Some(Step::MultiSelectOrCustom { custom_open, .. }) => *custom_open,
            _ => false,
        }
    }

    /// The answer bar's view for the current step: the body rows — the
    /// progress counter when the form holds more than one step, the
    /// agent's message, the step's own question with its description,
    /// the option rows with the highlighted one marked — whether the
    /// bar takes a typed input, and the hint with the position
    /// counter. Long lists show a window of [`OPTION_WINDOW`] rows
    /// around the highlighted option; the counter keeps the position
    /// visible.
    pub(crate) fn bar_view(&self, width: u16) -> (Vec<BarRow>, bool, String) {
        let wrap = textwrap::Options::new(usize::from(width.saturating_sub(3)).max(1));
        let wrapped = textwrap::fill(&self.message, &wrap);
        let mut message_lines = wrapped.lines();
        let mut rows: Vec<BarRow> = Vec::new();
        if self.steps.len() > 1 {
            rows.push(BarRow::Progress(
                format!(
                    "Question {} of {}",
                    self.step.saturating_add(1),
                    self.steps.len()
                ),
                message_lines.next().map(str::to_owned),
            ));
        }
        rows.extend(message_lines.map(|line| BarRow::Muted(line.to_owned())));
        let view = match self.steps.get(self.step) {
            Some(Step::Options {
                options,
                selected,
                heading,
                property,
            }) => {
                Self::push_heading(&mut rows, heading, &self.message);
                rows.extend(
                    window_around(options.len(), *selected, OPTION_WINDOW).map(|index| {
                        let (title, description) = (&options[index].1, &options[index].2);
                        let marker = if index == *selected { "›" } else { " " };
                        let row = format!("{marker} {}. {title}", index.saturating_add(1));
                        if index == *selected {
                            BarRow::Selected(row, description.clone())
                        } else {
                            BarRow::Option(row, description.clone())
                        }
                    }),
                );
                let named = self.hint_name(heading.title.as_deref(), property);
                let hint = format!(
                    " {named}{} of {} ·{}",
                    selected.saturating_add(1),
                    options.len(),
                    select_hint(options.len())
                );
                (false, hint)
            }
            Some(Step::ChoiceOrCustom {
                heading,
                custom_heading,
                options,
                selected,
                custom_open,
                ..
            }) => {
                Self::push_heading(&mut rows, heading, &self.message);
                let custom_index = options.len();
                rows.extend(
                    window_around(custom_index, *selected, OPTION_WINDOW).map(|index| {
                        let (title, description) = (&options[index].1, &options[index].2);
                        let marker = if index == *selected { "›" } else { " " };
                        let row = format!("{marker} {}. {title}", index.saturating_add(1));
                        if index == *selected {
                            BarRow::Selected(row, description.clone())
                        } else {
                            BarRow::Option(row, description.clone())
                        }
                    }),
                );
                // The custom alternative closes the list as its own
                // numbered entry; only confirming it opens the input.
                let entry = custom_heading.title.as_deref().unwrap_or("Other…");
                let marker = if *selected == custom_index {
                    "›"
                } else {
                    " "
                };
                let row = format!("{marker} {}. {entry}", custom_index.saturating_add(1));
                rows.push(if *selected == custom_index {
                    BarRow::Selected(row, custom_heading.description.clone())
                } else {
                    BarRow::Option(row, custom_heading.description.clone())
                });
                let hint = if *custom_open && *selected == custom_index {
                    TYPING_HINT.to_owned()
                } else {
                    format!(
                        " {} of {} ·{}",
                        selected.saturating_add(1),
                        custom_index.saturating_add(1),
                        choice_hint(custom_index.saturating_add(1))
                    )
                };
                (*custom_open && *selected == custom_index, hint)
            }
            Some(Step::MultiSelect {
                heading,
                property,
                options,
                highlighted,
                picked,
                ..
            }) => {
                Self::push_heading(&mut rows, heading, &self.message);
                rows.extend(
                    window_around(options.len(), *highlighted, OPTION_WINDOW).map(|index| {
                        let (title, description) = (&options[index].1, &options[index].2);
                        let check = if picked.contains(&index) { "✓" } else { "·" };
                        let marker = if index == *highlighted { "›" } else { " " };
                        let row = format!("{marker} {check} {title}");
                        if index == *highlighted {
                            BarRow::Selected(row, description.clone())
                        } else {
                            BarRow::Option(row, description.clone())
                        }
                    }),
                );
                let named = self.hint_name(heading.title.as_deref(), property);
                let hint = format!(
                    " {named}{} picked ·{}",
                    picked.len(),
                    toggle_hint(options.len())
                );
                (false, hint)
            }
            Some(Step::MultiSelectOrCustom {
                heading,
                custom_heading,
                options,
                highlighted,
                picked,
                custom_open,
                ..
            }) => {
                Self::push_heading(&mut rows, heading, &self.message);
                let custom_index = options.len();
                rows.extend(
                    window_around(custom_index, *highlighted, OPTION_WINDOW).map(|index| {
                        let (title, description) = (&options[index].1, &options[index].2);
                        let check = if picked.contains(&index) { "✓" } else { "·" };
                        let marker = if index == *highlighted { "›" } else { " " };
                        let row = format!("{marker} {check} {title}");
                        if index == *highlighted {
                            BarRow::Selected(row, description.clone())
                        } else {
                            BarRow::Option(row, description.clone())
                        }
                    }),
                );
                // The custom alternative closes the list as its own
                // entry; only confirming it opens the input.
                let entry = custom_heading.title.as_deref().unwrap_or("Other…");
                let marker = if *highlighted == custom_index {
                    "›"
                } else {
                    " "
                };
                let row = format!("{marker}   {entry}");
                rows.push(if *highlighted == custom_index {
                    BarRow::Selected(row, custom_heading.description.clone())
                } else {
                    BarRow::Option(row, custom_heading.description.clone())
                });
                let open = *custom_open && *highlighted == custom_index;
                let hint = if open {
                    MULTI_TYPING_HINT.to_owned()
                } else {
                    format!(
                        " {} picked ·{}",
                        picked.len(),
                        toggle_custom_hint(custom_index.saturating_add(1))
                    )
                };
                (open, hint)
            }
            Some(Step::Text {
                property,
                heading,
                numeric,
                ..
            }) => {
                // The typed answer needs the input row: the question
                // the user answers sits right above it.
                Self::push_heading(&mut rows, heading, &self.message);
                let kind = match numeric {
                    Some(Numeric::Whole) => "(whole number)",
                    Some(Numeric::Decimal) => "(number)",
                    None => "",
                };
                let named = self.hint_name(heading.title.as_deref(), property);
                let hint = format!(" {named}{kind} ·{TEXT_HINT}");
                (true, hint)
            }
            _ => (false, URL_HINT.to_owned()),
        };
        let (takes_input, hint) = view;
        (rows, takes_input, hint)
    }

    /// Pushes the step's own question above the bar's body when the
    /// schema titles it: the title plain, the description muted.
    fn push_heading(rows: &mut Vec<BarRow>, heading: &Heading, message: &str) {
        if let Some(title) = heading.title.as_deref().filter(|title| *title != message) {
            rows.push(BarRow::Plain(title.to_owned(), heading.description.clone()));
        }
    }

    /// The property name that prefixes the hint, named only when the
    /// question has more than one step; the step's title outranks the
    /// property name.
    fn hint_name(&self, title: Option<&str>, property: &str) -> String {
        if self.steps.len() > 1 {
            format!("{} ·", title.unwrap_or(property))
        } else {
            String::new()
        }
    }

    /// Handles the key press against the question. The typed text goes
    /// into the prompt input the caller passes for a typed answer; the
    /// viewer's own keys (Ctrl+C, the log popup, scrolling) never
    /// reach here.
    pub(crate) fn handle(
        &mut self,
        key: KeyEvent,
        textarea: &mut TextArea<'static>,
    ) -> QuestionKey {
        // Esc declines the whole question, at every step; Ctrl+C and
        // the rest of the viewer's keys never reach here.
        if key.code == KeyCode::Esc {
            self.decline();
            return QuestionKey::Declined;
        }
        if self.url.is_some() {
            return match key.code {
                KeyCode::Enter => {
                    self.accept_url();
                    QuestionKey::Answered("opened the URL".to_owned())
                }
                KeyCode::Esc => {
                    self.decline();
                    QuestionKey::Declined
                }
                _ => QuestionKey::Pending,
            };
        }
        let Some(step) = self.steps.get_mut(self.step) else {
            return QuestionKey::Pending;
        };
        match step.handle(key, textarea) {
            Outcome::Pending => QuestionKey::Pending,
            Outcome::Skip => self.advance("skipped".to_owned()),
            Outcome::Answer {
                property,
                value,
                text,
            } => self.record_and_advance_with(property, value, text),
        }
    }

    /// Moves to the next step, answering the question once the last
    /// step is done. `answer` is what the transcript records for the
    /// step that just ended.
    fn advance(&mut self, answer: String) -> QuestionKey {
        self.step = self.step.saturating_add(1);
        if self.step < self.steps.len() {
            return QuestionKey::StepAnswered(answer);
        }
        let content = std::mem::take(&mut self.answers);
        self.send(CreateElicitationResponse::new(ElicitationAction::Accept(
            ElicitationAcceptAction::new().content(Some(content)),
        )));
        QuestionKey::Answered(answer)
    }

    /// Records `value` under `property` and moves to the next step,
    /// answering the question once the last step is done. The
    /// transcript records `answer`.
    fn record_and_advance_with(
        &mut self,
        property: String,
        value: ElicitationContentValue,
        answer: String,
    ) -> QuestionKey {
        self.answers.insert(property, value);
        self.advance(answer)
    }

    /// Answers with the empty accept a URL-mode question takes once
    /// the user has been to the URL.
    fn accept_url(&mut self) {
        if self.url.is_some() {
            self.send(CreateElicitationResponse::new(ElicitationAction::Accept(
                ElicitationAcceptAction::new(),
            )));
        }
    }

    /// Answers with a decline.
    pub(crate) fn decline(&mut self) {
        self.send(CreateElicitationResponse::new(ElicitationAction::Decline));
    }

    /// Sends `response` over the reply channel, when it is still open.
    fn send(&mut self, response: CreateElicitationResponse) {
        if let Some(reply) = self.reply.take() {
            match serde_json::to_string(&response) {
                Ok(answer) => tracing::debug!(%answer, "elicitation answered"),
                Err(error) => tracing::debug!(%error, "elicitation answered"),
            }
            let _ = reply.send(response);
        }
    }
}

/// A question the viewer cannot answer: it carries the message and the
/// property detail the transcript shows, and the reply channel the
/// decline travels through.
pub(crate) struct Unsupported {
    message: String,
    detail: String,
    reply: oneshot::Sender<CreateElicitationResponse>,
}

impl Unsupported {
    /// Wraps `message`, the unsupported shapes' `detail`, and the
    /// `reply` channel the decline answers on.
    fn new(
        message: String,
        detail: String,
        reply: oneshot::Sender<CreateElicitationResponse>,
    ) -> Self {
        Self {
            message,
            detail,
            reply,
        }
    }

    /// The unsupported shapes, for the transcript's notice.
    pub(crate) fn detail(&self) -> &str {
        &self.detail
    }

    /// Answers the question with a decline.
    pub(crate) fn decline(self) {
        let _ = self
            .reply
            .send(CreateElicitationResponse::new(ElicitationAction::Decline));
    }
}

impl std::fmt::Debug for Unsupported {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Unsupported")
            .field("message", &self.message)
            .field("detail", &self.detail)
            .finish()
    }
}

#[cfg(test)]
#[expect(
    clippy::disallowed_macros,
    reason = "these tests pin the ACP wire contract; comparing a typed struct \
              against its own serialization would prove nothing"
)]
mod tests {
    use super::*;
    use kid_agentic_coding_acp::{
        ElicitationFormMode, ElicitationSchema, ElicitationSessionScope, ElicitationUrlMode,
        EnumOption, SessionId, StringPropertySchema, ToolCallId,
    };
    use ratatui::crossterm::event::KeyModifiers;

    fn key(code: KeyCode) -> KeyEvent {
        KeyEvent::new(code, KeyModifiers::NONE)
    }

    fn form(name: &str, property: ElicitationPropertySchema) -> CreateElicitationRequest {
        let scope = ElicitationSessionScope::new(SessionId::from("s"));
        let schema = ElicitationSchema::new().property(name, property, true);
        CreateElicitationRequest::new(ElicitationFormMode::new(scope, schema), "Which one?")
    }

    fn option_request() -> CreateElicitationRequest {
        form(
            "choice",
            ElicitationPropertySchema::String(StringPropertySchema::new().one_of(Some(vec![
                EnumOption::new("a", "Option A"),
                EnumOption::new("b", "Option B"),
            ]))),
        )
    }

    fn text_request() -> CreateElicitationRequest {
        form(
            "name",
            ElicitationPropertySchema::String(StringPropertySchema::new()),
        )
    }

    fn multi_property_request() -> CreateElicitationRequest {
        let scope = ElicitationSessionScope::new(SessionId::from("s"));
        let schema = ElicitationSchema::new()
            .property(
                "choice",
                ElicitationPropertySchema::String(
                    StringPropertySchema::new()
                        .one_of(Some(vec![EnumOption::new("a", "Option A")])),
                ),
                true,
            )
            .property(
                "name",
                ElicitationPropertySchema::String(StringPropertySchema::new()),
                true,
            );
        CreateElicitationRequest::new(ElicitationFormMode::new(scope, schema), "Fill the form")
    }

    fn receive(
        mut reply: oneshot::Receiver<CreateElicitationResponse>,
    ) -> CreateElicitationResponse {
        reply.try_recv().expect("the answer arrived")
    }

    fn accepted_content(response: &CreateElicitationResponse) -> (String, ElicitationContentValue) {
        let ElicitationAction::Accept(accept) = &response.action else {
            panic!("the answer is an accept");
        };
        let content = accept.content.as_ref().expect("the content");
        let (property, value) = content.iter().next().expect("one property");
        (property.clone(), value.clone())
    }

    fn step_answered(key: QuestionKey) -> String {
        let QuestionKey::StepAnswered(text) = key else {
            panic!("the step was answered");
        };
        text
    }

    #[test]
    fn an_option_question_carries_the_titles() {
        let (reply, _rx) = oneshot::channel();

        let question = PendingQuestion::from_request(option_request(), reply).expect("supported");

        assert_eq!(question.message(), "Which one?");
        let (rows, _, _) = question.bar_view(80);
        assert_eq!(
            rows[1..].iter().map(|row| row.text()).collect::<Vec<_>>(),
            vec!["› 1. Option A", "  2. Option B"]
        );
        assert!(!question.is_free_text());
    }

    #[test]
    fn enter_answers_the_highlighted_option() {
        let (reply, rx) = oneshot::channel();
        let mut question =
            PendingQuestion::from_request(option_request(), reply).expect("supported");
        let mut textarea = TextArea::default();

        let answered = question.handle(key(KeyCode::Enter), &mut textarea);

        assert_eq!(
            answered,
            QuestionKey::Answered("Option A".to_owned()),
            "the first option is highlighted"
        );
        assert_eq!(
            accepted_content(&receive(rx)),
            (
                "choice".to_owned(),
                ElicitationContentValue::String("a".to_owned())
            )
        );
    }

    #[test]
    fn a_digit_moves_the_highlight_and_enter_answers() {
        let (reply, rx) = oneshot::channel();
        let mut question =
            PendingQuestion::from_request(option_request(), reply).expect("supported");
        let mut textarea = TextArea::default();

        // The digit only moves the highlight; the answer waits for
        // Enter.
        let pending = question.handle(key(KeyCode::Char('2')), &mut textarea);
        assert_eq!(pending, QuestionKey::Pending, "the digit does not commit");

        let answered = question.handle(key(KeyCode::Enter), &mut textarea);
        assert_eq!(answered, QuestionKey::Answered("Option B".to_owned()));
        assert_eq!(
            accepted_content(&receive(rx)),
            (
                "choice".to_owned(),
                ElicitationContentValue::String("b".to_owned())
            )
        );
    }

    #[test]
    fn arrow_up_moves_one_entry_back_including_the_custom_entry() {
        let (reply, rx) = oneshot::channel();
        let scope = ElicitationSessionScope::new(SessionId::from("s"));
        let schema = ElicitationSchema::new().property(
            "choice",
            ElicitationPropertySchema::String(StringPropertySchema::new().one_of(Some(vec![
                EnumOption::new("a", "Option A"),
                EnumOption::new("b", "Option B"),
                EnumOption::new("c", "Option C"),
            ]))),
            true,
        );
        let request =
            CreateElicitationRequest::new(ElicitationFormMode::new(scope, schema), "Which one?");
        let mut question = PendingQuestion::from_request(request, reply).expect("supported");
        let mut textarea = TextArea::default();

        // Down reaches the first option; Up must step exactly one
        // entry back — not jump over it.
        question.handle(key(KeyCode::Down), &mut textarea);
        question.handle(key(KeyCode::Up), &mut textarea);

        let (rows, _, hint) = question.bar_view(80);
        assert!(
            rows.iter().any(
                |row| matches!(row, BarRow::Selected(text, _) if text.contains("1. Option A"))
            ),
            "one Up step returns to the first option: {rows:?}"
        );
        assert!(
            hint.contains("1-3 select"),
            "the digit range fits the entries: {hint}"
        );
        drop(rx);
    }

    #[test]
    fn arrow_keys_move_the_highlight_before_enter_answers() {
        let (reply, rx) = oneshot::channel();
        let mut question =
            PendingQuestion::from_request(option_request(), reply).expect("supported");
        let mut textarea = TextArea::default();

        question.handle(key(KeyCode::Down), &mut textarea);
        question.handle(key(KeyCode::Up), &mut textarea);
        question.handle(key(KeyCode::Up), &mut textarea);

        let (rows, _, _) = question.bar_view(80);
        assert!(
            rows.iter()
                .any(|row| matches!(row, BarRow::Selected(text, _) if text.contains("Option B"))),
            "the highlight wrapped to the last option: {rows:?}"
        );
        let answered = question.handle(key(KeyCode::Enter), &mut textarea);
        assert_eq!(answered, QuestionKey::Answered("Option B".to_owned()));
        assert_eq!(
            accepted_content(&receive(rx)),
            (
                "choice".to_owned(),
                ElicitationContentValue::String("b".to_owned())
            )
        );
    }

    #[test]
    fn esc_declines_and_the_answer_travels() {
        let (reply, rx) = oneshot::channel();
        let mut question =
            PendingQuestion::from_request(option_request(), reply).expect("supported");
        let mut textarea = TextArea::default();

        let declined = question.handle(key(KeyCode::Esc), &mut textarea);

        assert_eq!(declined, QuestionKey::Declined);
        assert!(matches!(receive(rx).action, ElicitationAction::Decline));
    }

    #[test]
    fn a_typed_answer_fills_its_property() {
        let (reply, rx) = oneshot::channel();
        let mut question = PendingQuestion::from_request(text_request(), reply).expect("supported");
        assert!(question.is_free_text());
        let mut textarea = TextArea::default();

        for digit in "drossos".chars() {
            question.handle(key(KeyCode::Char(digit)), &mut textarea);
        }
        let answered = question.handle(key(KeyCode::Enter), &mut textarea);

        assert_eq!(answered, QuestionKey::Answered("name: drossos".to_owned()));
        assert_eq!(
            accepted_content(&receive(rx)),
            (
                "name".to_owned(),
                ElicitationContentValue::String("drossos".to_owned())
            )
        );
    }

    #[test]
    fn an_empty_typed_answer_stays_pending() {
        let (reply, _rx) = oneshot::channel();
        let mut question = PendingQuestion::from_request(text_request(), reply).expect("supported");
        let mut textarea = TextArea::default();

        let pending = question.handle(key(KeyCode::Enter), &mut textarea);

        assert_eq!(pending, QuestionKey::Pending);
    }

    #[test]
    fn a_whole_number_answer_must_parse() {
        let (reply, _rx) = oneshot::channel();
        let request = form(
            "count",
            ElicitationPropertySchema::Integer(kid_agentic_coding_acp::IntegerPropertySchema::new()),
        );
        let mut question = PendingQuestion::from_request(request, reply).expect("supported");
        let mut textarea = TextArea::default();

        for digit in "abc".chars() {
            question.handle(key(KeyCode::Char(digit)), &mut textarea);
        }
        assert_eq!(
            question.handle(key(KeyCode::Enter), &mut textarea),
            QuestionKey::Pending
        );

        // The user fixes the answer in place.
        textarea.select_all();
        textarea.cut();
        for digit in "42".chars() {
            question.handle(key(KeyCode::Char(digit)), &mut textarea);
        }
        let answered = question.handle(key(KeyCode::Enter), &mut textarea);
        assert_eq!(answered, QuestionKey::Answered("count: 42".to_owned()));
    }

    #[test]
    fn a_multi_select_step_toggles_and_confirms() {
        let (reply, rx) = oneshot::channel();
        let request = form(
            "picks",
            ElicitationPropertySchema::Array(
                kid_agentic_coding_acp::MultiSelectPropertySchema::new(vec![
                    "alpha".to_owned(),
                    "beta".to_owned(),
                ]),
            ),
        );
        let mut question = PendingQuestion::from_request(request, reply).expect("supported");
        let mut textarea = TextArea::default();

        question.handle(key(KeyCode::Char('1')), &mut textarea);
        question.handle(key(KeyCode::Down), &mut textarea);
        question.handle(key(KeyCode::Char(' ')), &mut textarea);
        let answered = question.handle(key(KeyCode::Enter), &mut textarea);

        assert_eq!(answered, QuestionKey::Answered("alpha, beta".to_owned()));
        let (_, value) = accepted_content(&receive(rx));
        assert_eq!(
            value,
            ElicitationContentValue::StringArray(vec!["alpha".to_owned(), "beta".to_owned()])
        );
    }

    #[test]
    fn a_multi_select_respects_its_minimum() {
        let (reply, _rx) = oneshot::channel();
        let mut multi =
            kid_agentic_coding_acp::MultiSelectPropertySchema::new(vec!["alpha".to_owned()]);
        multi.min_items = Some(1);
        let request = form("picks", ElicitationPropertySchema::Array(multi));
        let mut question = PendingQuestion::from_request(request, reply).expect("supported");
        let mut textarea = TextArea::default();

        let pending = question.handle(key(KeyCode::Enter), &mut textarea);

        assert_eq!(pending, QuestionKey::Pending, "below the minimum");
    }

    #[test]
    fn a_multi_property_form_is_answered_in_one_accept() {
        let (reply, rx) = oneshot::channel();
        let mut question =
            PendingQuestion::from_request(multi_property_request(), reply).expect("supported");
        let mut textarea = TextArea::default();

        let first = question.handle(key(KeyCode::Enter), &mut textarea);
        assert_eq!(step_answered(first), "Option A", "the first step answered");
        let (_, _, hint) = question.bar_view(80);
        assert!(hint.contains("name"), "the second step asks: {hint}");

        for digit in "kim".chars() {
            question.handle(key(KeyCode::Char(digit)), &mut textarea);
        }
        let answered = question.handle(key(KeyCode::Enter), &mut textarea);
        assert_eq!(answered, QuestionKey::Answered("name: kim".to_owned()));

        let response = receive(rx);
        let ElicitationAction::Accept(accept) = &response.action else {
            panic!("the answer is an accept");
        };
        let content = accept.content.as_ref().expect("the content");
        assert_eq!(content.len(), 2, "both answers in one accept");
        assert_eq!(
            content["choice"],
            ElicitationContentValue::String("a".to_owned())
        );
        assert_eq!(
            content["name"],
            ElicitationContentValue::String("kim".to_owned())
        );
    }

    #[test]
    fn a_multi_step_question_shows_its_progress() {
        let (reply, _rx) = oneshot::channel();
        let mut question =
            PendingQuestion::from_request(multi_property_request(), reply).expect("supported");
        let mut textarea = TextArea::default();

        let (rows, _, _) = question.bar_view(80);
        assert_eq!(
            rows[0].text(),
            "Question 1 of 2",
            "the progress leads the bar"
        );
        assert_eq!(
            rows[0].detail(),
            Some("Fill the form"),
            "the message rides along on the progress row"
        );
        assert!(
            rows[1..].iter().all(|row| row.text() != "Fill the form"),
            "the message is not repeated below"
        );

        question.handle(key(KeyCode::Enter), &mut textarea);
        let (rows, _, _) = question.bar_view(80);
        assert_eq!(rows[0].text(), "Question 2 of 2", "the counter advances");

        let (reply, rx) = oneshot::channel();
        let question = PendingQuestion::from_request(option_request(), reply).expect("supported");
        let (rows, _, _) = question.bar_view(80);
        assert!(
            rows.iter().all(|row| !matches!(row, BarRow::Progress(..))),
            "a single step needs no counter"
        );
        drop(rx);
    }

    #[test]
    fn a_url_question_accepts_with_enter_and_declines_with_esc() {
        let (reply, rx) = oneshot::channel();
        let request = CreateElicitationRequest::new(
            ElicitationMode::Url(ElicitationUrlMode::new(
                ElicitationSessionScope::new(SessionId::from("s")),
                "elicit-1",
                "https://example.com/auth",
            )),
            "Open the URL",
        );
        let mut question = PendingQuestion::from_request(request, reply).expect("supported");
        assert_eq!(question.url(), Some("https://example.com/auth"));
        let mut textarea = TextArea::default();

        let answered = question.handle(key(KeyCode::Enter), &mut textarea);
        assert_eq!(answered, QuestionKey::Answered("opened the URL".to_owned()));
        assert!(matches!(receive(rx).action, ElicitationAction::Accept(_)));

        let (reply, rx) = oneshot::channel();
        let request = CreateElicitationRequest::new(
            ElicitationMode::Url(ElicitationUrlMode::new(
                ElicitationSessionScope::new(SessionId::from("s")),
                "elicit-1",
                "https://example.com/auth",
            )),
            "Open the URL",
        );
        let mut question = PendingQuestion::from_request(request, reply).expect("supported");
        let declined = question.handle(key(KeyCode::Esc), &mut textarea);
        assert_eq!(declined, QuestionKey::Declined);
        assert!(matches!(receive(rx).action, ElicitationAction::Decline));
    }

    #[test]
    fn the_accept_answer_takes_the_protocol_shape() {
        // The ACP wire contract: {"action":"accept","content":{…}} — a
        // mismatched shape is what an agent would reject, leaving its
        // question tool pending.
        let response = CreateElicitationResponse::new(ElicitationAction::Accept(
            ElicitationAcceptAction::new().content(Some(BTreeMap::from([(
                "choice".to_owned(),
                ElicitationContentValue::String("a".to_owned()),
            )]))),
        ));

        let json = serde_json::to_value(&response).expect("the response serializes");
        assert_eq!(
            json,
            serde_json::json!({
                "action": "accept",
                "content": { "choice": "a" }
            })
        );
    }

    #[test]
    fn the_decline_answer_takes_the_protocol_shape() {
        let response = CreateElicitationResponse::new(ElicitationAction::Decline);

        let json = serde_json::to_value(&response).expect("the response serializes");
        assert_eq!(json, serde_json::json!({ "action": "decline" }));
    }

    #[test]
    fn an_untitled_boolean_is_answered_yes_or_no() {
        let (reply, rx) = oneshot::channel();
        let request = form(
            "confirm",
            ElicitationPropertySchema::Boolean(kid_agentic_coding_acp::BooleanPropertySchema::new()),
        );
        let mut question = PendingQuestion::from_request(request, reply).expect("supported");
        let (rows, _, _) = question.bar_view(80);
        assert_eq!(
            rows[1..].iter().map(|row| row.text()).collect::<Vec<_>>(),
            vec!["› 1. Yes", "  2. No"]
        );
        let mut textarea = TextArea::default();

        // The digit moves the highlight; Enter answers it.
        question.handle(key(KeyCode::Char('2')), &mut textarea);
        let answered = question.handle(key(KeyCode::Enter), &mut textarea);

        assert_eq!(answered, QuestionKey::Answered("No".to_owned()));
        let (_, value) = accepted_content(&receive(rx));
        assert_eq!(value, ElicitationContentValue::Boolean(false));
    }

    #[test]
    fn the_question_knows_the_tool_call_its_scope_ties_it_to() {
        let (reply, _rx) = oneshot::channel();
        let scope = ElicitationSessionScope::new(SessionId::from("s"))
            .tool_call_id(ToolCallId::new("call-1"));
        let schema = ElicitationSchema::new().property(
            "choice",
            ElicitationPropertySchema::String(
                StringPropertySchema::new().one_of(Some(vec![EnumOption::new("a", "Option A")])),
            ),
            true,
        );
        let request =
            CreateElicitationRequest::new(ElicitationFormMode::new(scope, schema), "Which one?");

        let question = PendingQuestion::from_request(request, reply).expect("supported");

        assert_eq!(
            question.tool_call_id(),
            Some("call-1"),
            "the scope's tool call travels with the question"
        );
    }

    #[test]
    fn a_question_without_a_tool_call_scope_carries_none() {
        let (reply, _rx) = oneshot::channel();

        let question = PendingQuestion::from_request(option_request(), reply).expect("supported");

        assert_eq!(question.tool_call_id(), None);
    }

    #[test]
    fn the_bar_shows_every_option() {
        let (reply, _rx) = oneshot::channel();
        let mut question =
            PendingQuestion::from_request(option_request(), reply).expect("supported");
        question.handle(key(KeyCode::Down), &mut TextArea::default());

        let (rows, takes_input, hint) = question.bar_view(80);

        assert_eq!(rows[0].text(), "Which one?", "the message shows");
        assert_eq!(rows.len(), 3, "the message and every option show");
        assert!(
            rows.iter()
                .any(|row| matches!(row, BarRow::Selected(text, _) if text.contains("Option B"))),
            "the highlighted option is marked"
        );
        assert!(!takes_input, "an options step takes no typed input");
        assert!(hint.contains("1-2 select"), "the digit range fits");
    }

    #[test]
    fn the_bar_shows_the_step_s_own_question() {
        let (reply, rx) = oneshot::channel();
        let scope = ElicitationSessionScope::new(SessionId::from("s"));
        let schema = ElicitationSchema::new()
            .property(
                "q0",
                ElicitationPropertySchema::String(
                    StringPropertySchema::new()
                        .title("Wie geht's?")
                        .one_of(Some(vec![EnumOption::new("a", "Sehr gut")])),
                ),
                true,
            )
            .property(
                "q0_custom",
                ElicitationPropertySchema::String(
                    StringPropertySchema::new().title("Wie geht's? (other)"),
                ),
                false,
            );
        let request =
            CreateElicitationRequest::new(ElicitationFormMode::new(scope, schema), "Questions");
        let mut question = PendingQuestion::from_request(request, reply).expect("supported");

        let (rows, takes_input, hint) = question.bar_view(80);
        assert_eq!(
            rows[1].text(),
            "Wie geht's?",
            "the step's own question shows"
        );
        assert!(
            rows.iter()
                .any(|row| row.text().contains("Wie geht's? (other)")),
            "the custom alternative shows as the list's extra entry"
        );
        assert!(
            !takes_input,
            "the input opens only once custom is confirmed"
        );
        assert!(
            hint.contains("1-2 select"),
            "the counter counts the custom entry"
        );

        // Picking the option answers the whole question: the custom
        // alternative travels with no value.
        let answered = question.handle(key(KeyCode::Enter), &mut TextArea::default());
        assert_eq!(answered, QuestionKey::Answered("Sehr gut".to_owned()));
        let json = serde_json::to_value(receive(rx)).expect("the response serializes");
        assert_eq!(
            json,
            serde_json::json!({ "action": "accept", "content": { "q0": "a" } })
        );
    }

    #[test]
    fn a_typed_custom_answer_answers_instead_of_the_option() {
        let (reply, rx) = oneshot::channel();
        let scope = ElicitationSessionScope::new(SessionId::from("s"));
        let schema = ElicitationSchema::new()
            .property(
                "q0",
                ElicitationPropertySchema::String(
                    StringPropertySchema::new()
                        .title("Wie geht's?")
                        .one_of(Some(vec![EnumOption::new("a", "Sehr gut")])),
                ),
                true,
            )
            .property(
                "q0_custom",
                ElicitationPropertySchema::String(
                    StringPropertySchema::new().title("Wie geht's? (other)"),
                ),
                false,
            );
        let request =
            CreateElicitationRequest::new(ElicitationFormMode::new(scope, schema), "Questions");
        let mut question = PendingQuestion::from_request(request, reply).expect("supported");
        let mut textarea = TextArea::default();

        // Typing is gated: only confirming the custom entry with
        // Enter opens the input, so the letters land nowhere before
        // that — not even after the digit highlighted it.
        for digit in "ganz gut".chars() {
            question.handle(key(KeyCode::Char(digit)), &mut textarea);
        }
        assert!(
            textarea.lines().iter().all(String::is_empty),
            "typing is gated"
        );

        question.handle(key(KeyCode::Char('2')), &mut textarea);
        for digit in "ganz gut".chars() {
            question.handle(key(KeyCode::Char(digit)), &mut textarea);
        }
        assert!(
            textarea.lines().iter().all(String::is_empty),
            "the highlight alone does not open the input"
        );

        question.handle(key(KeyCode::Enter), &mut textarea);
        for digit in "ganz gut".chars() {
            question.handle(key(KeyCode::Char(digit)), &mut textarea);
        }
        let answered = question.handle(key(KeyCode::Enter), &mut textarea);

        assert_eq!(answered, QuestionKey::Answered("ganz gut".to_owned()));
        let json = serde_json::to_value(receive(rx)).expect("the response serializes");
        assert_eq!(
            json,
            serde_json::json!({ "action": "accept", "content": { "q0_custom": "ganz gut" } })
        );
    }

    #[test]
    fn a_multi_select_pair_merges_into_one_step() {
        let (reply, rx) = oneshot::channel();
        let scope = ElicitationSessionScope::new(SessionId::from("s"));
        let schema = ElicitationSchema::new()
            .property(
                "picks",
                ElicitationPropertySchema::Array(
                    kid_agentic_coding_acp::MultiSelectPropertySchema::new(vec![
                        "alpha".to_owned(),
                        "beta".to_owned(),
                    ]),
                ),
                false,
            )
            .property(
                "picks_custom",
                ElicitationPropertySchema::String(StringPropertySchema::new()),
                false,
            );
        let request =
            CreateElicitationRequest::new(ElicitationFormMode::new(scope, schema), "Questions");
        let mut question = PendingQuestion::from_request(request, reply).expect("supported");
        let mut textarea = TextArea::default();

        question.handle(key(KeyCode::Char('1')), &mut textarea);
        // The custom entry takes the digit to highlight it, Enter
        // opens the input for the own answer.
        question.handle(key(KeyCode::Char('3')), &mut textarea);
        question.handle(key(KeyCode::Enter), &mut textarea);
        for digit in "gamma".chars() {
            question.handle(key(KeyCode::Char(digit)), &mut textarea);
        }
        let answered = question.handle(key(KeyCode::Enter), &mut textarea);

        assert_eq!(answered, QuestionKey::Answered("alpha, gamma".to_owned()));
        let json = serde_json::to_value(receive(rx)).expect("the response serializes");
        assert_eq!(
            json,
            serde_json::json!({
                "action": "accept",
                "content": { "picks": ["alpha", "gamma"] }
            })
        );
    }

    #[test]
    fn an_optional_typed_answer_skips_on_an_empty_enter() {
        let (reply, rx) = oneshot::channel();
        let scope = ElicitationSessionScope::new(SessionId::from("s"));
        let schema = ElicitationSchema::new().property(
            "q0_custom",
            ElicitationPropertySchema::String(StringPropertySchema::new()),
            false,
        );
        let request =
            CreateElicitationRequest::new(ElicitationFormMode::new(scope, schema), "Questions");
        let mut question = PendingQuestion::from_request(request, reply).expect("supported");
        let mut textarea = TextArea::default();

        let skipped = question.handle(key(KeyCode::Enter), &mut textarea);
        assert_eq!(skipped, QuestionKey::Answered("skipped".to_owned()));

        // The skipped property travels with no value at all.
        let json = serde_json::to_value(receive(rx)).expect("the response serializes");
        assert_eq!(
            json,
            serde_json::json!({ "action": "accept", "content": {} })
        );
    }

    #[test]
    fn a_required_typed_answer_stays_open_on_an_empty_enter() {
        let (reply, _rx) = oneshot::channel();
        let request = form(
            "name",
            ElicitationPropertySchema::String(StringPropertySchema::new()),
        );
        let mut question = PendingQuestion::from_request(request, reply).expect("supported");
        let mut textarea = TextArea::default();

        let pending = question.handle(key(KeyCode::Enter), &mut textarea);

        assert_eq!(
            pending,
            QuestionKey::Pending,
            "a required property cannot skip"
        );
    }

    #[test]
    fn a_long_option_list_shows_a_window_and_its_counter() {
        let (reply, _rx) = oneshot::channel();
        let options: Vec<EnumOption> = (0..12)
            .map(|index| EnumOption::new(format!("v{index}"), format!("Option {index}")))
            .collect();
        let request = form(
            "choice",
            ElicitationPropertySchema::String(StringPropertySchema::new().one_of(Some(options))),
        );
        let mut question = PendingQuestion::from_request(request, reply).expect("supported");
        let mut textarea = TextArea::default();

        // Long lists show a window around the highlight; the counter
        // keeps the position visible.
        let (rows, _, hint) = question.bar_view(80);
        assert_eq!(
            rows.len(),
            OPTION_WINDOW + 1,
            "the list is windowed, message above"
        );
        assert!(hint.contains("1 of 12"), "the counter shows the total");
        assert!(
            rows[1].text().contains("1. Option 0"),
            "the window opens at the top"
        );

        for _ in 0..5 {
            question.handle(key(KeyCode::Down), &mut textarea);
        }
        let (rows, _, hint) = question.bar_view(80);
        assert!(
            rows.iter().any(
                |row| matches!(row, BarRow::Selected(text, _) if text.contains("6. Option 5"))
            ),
            "the window follows the highlight"
        );
        assert!(hint.contains("6 of 12"));
    }

    #[test]
    fn a_multi_select_marks_its_picks_in_the_bar() {
        let (reply, _rx) = oneshot::channel();
        let request = form(
            "picks",
            ElicitationPropertySchema::Array(
                kid_agentic_coding_acp::MultiSelectPropertySchema::new(vec![
                    "alpha".to_owned(),
                    "beta".to_owned(),
                ]),
            ),
        );
        let mut question = PendingQuestion::from_request(request, reply).expect("supported");
        let mut textarea = TextArea::default();

        question.handle(key(KeyCode::Char('1')), &mut textarea);
        let (rows, _, hint) = question.bar_view(80);

        assert_eq!(rows.len(), 3, "the message and every option show");
        assert!(rows[1].text().contains("✓ alpha"), "the pick is checked");
        assert!(
            matches!(rows[1], BarRow::Selected(..)),
            "the highlight stays where it toggled"
        );
        assert!(rows[2].text().contains("· beta"), "the unpicked is open");
        assert!(hint.contains("1 picked"));
    }
}
