//! The `models` command: the models an agent offers, as the value ids
//! the `--model` and `--model-<workflow>` flags of `kid-agentic-coding`
//! expect.
//!
//! The output is a markdown list: the models with their human-readable
//! names, the current one marked, and — when the value ids carry them —
//! the model parameters as a sub-list. The listing is the agent's
//! session menu: what is selectable here is what a configured model
//! must match.

use std::path::PathBuf;

use kid_agentic_coding_acp::session::{Active, Session};
use kid_agentic_coding_acp::{Client, Connected, McpServers};

/// The `models` command's flags.
///
/// Empty for now; flags join here as the command grows.
#[derive(Clone, clap::Args)]
pub struct Flags {}

/// Runs the `models` command: opens a probe session on the agent and
/// lists its model menu.
pub async fn run(client: &Client<Connected>, cwd: PathBuf, _flags: &Flags) -> Result<(), String> {
    let session = client
        .new_session(cwd, McpServers::default(), None)
        .await
        .map_err(|error| format!("the probe session failed: {error}"))?;
    let result = print_models(&session);
    let _ = session.close().await;
    result
}

/// Prints the session's model menu as a markdown list, with the model
/// parameters as a sub-list.
fn print_models(session: &Session<Active>) -> Result<(), String> {
    let Some(selection) = session.model_selection() else {
        return Err(
            "the agent does not report a model selection: its sessions run on the agent's default model, and no model can be selected"
                .to_owned(),
        );
    };
    let current = selection.current().unwrap_or_default();
    let models = selection.named_values().collect::<Vec<_>>();
    println!("- models");
    for line in models_list(&models, current) {
        println!("{line}");
    }
    let parameters = parameter_overview(&models);
    if !parameters.is_empty() {
        println!("- model parameters");
        for line in parameters_list(&parameters) {
            println!("{line}");
        }
    }
    Ok(())
}

/// Collects the `[key=value]` parameters of every model value id: one
/// entry per parameter, with the values observed across all models, in
/// order of first appearance. This is how the agent's models are
/// configured — the parameters a `--model` value id may carry.
fn parameter_overview(models: &[(&str, &str)]) -> Vec<(String, Vec<String>)> {
    let mut order: Vec<String> = Vec::new();
    let mut values: Vec<Vec<String>> = Vec::new();
    for (value, _) in models {
        for (key, value) in parse_params(value).1 {
            if let Some(index) = order.iter().position(|seen| *seen == key) {
                if !values[index].contains(&value) {
                    values[index].push(value);
                }
            } else {
                order.push(key.clone());
                values.push(vec![value]);
            }
        }
    }
    order.into_iter().zip(values).collect()
}

/// Splits a model value id into its base id and its `key=value`
/// parameters: `grok-4.7[context=256k,fast=false]` becomes the pair of
/// `grok-4.7` and the two parameters. An id without a closed bracket
/// carries no parameters.
fn parse_params(value: &str) -> (String, Vec<(String, String)>) {
    let Some((base, rest)) = value.split_once('[') else {
        return (value.to_owned(), Vec::new());
    };
    let Some((params, closing)) = rest.split_once(']') else {
        return (value.to_owned(), Vec::new());
    };
    if !closing.is_empty() {
        return (value.to_owned(), Vec::new());
    }
    let params = params
        .split(',')
        .filter(|part| !part.trim().is_empty())
        .filter_map(|part| {
            part.split_once('=')
                .map(|(key, value)| (key.trim().to_owned(), value.trim().to_owned()))
        })
        .collect();
    (base.to_owned(), params)
}

/// Renders the parameter overview as indented markdown list entries:
/// one per parameter, with the values observed in the offered model
/// value ids — observed, not complete: the agent declares no value list
/// per parameter, only the precombined ids it offers.
fn parameters_list(parameters: &[(String, Vec<String>)]) -> Vec<String> {
    parameters
        .iter()
        .map(|(key, values)| {
            let values = values
                .iter()
                .map(|value| format!("`{value}`"))
                .collect::<Vec<_>>()
                .join(", ");
            format!("  - `{key}`: seen with {values}")
        })
        .collect()
}

/// Renders the model menu as indented markdown list entries: the value
/// id in backticks, the human-readable name behind a dash, the current
/// model marked.
fn models_list(models: &[(&str, &str)], current: &str) -> Vec<String> {
    models
        .iter()
        .map(|(value, name)| {
            let marker = if *value == current {
                " *(current)*"
            } else {
                ""
            };
            format!("  - `{value}` — {name}{marker}")
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::{models_list, parameter_overview, parameters_list, parse_params};

    #[test]
    fn an_id_with_brackets_splits_into_base_and_parameters() {
        let (base, params) = parse_params("grok-4.7[context=256k,fast=false]");

        assert_eq!(base, "grok-4.7");
        assert_eq!(
            params,
            vec![
                ("context".to_owned(), "256k".to_owned()),
                ("fast".to_owned(), "false".to_owned()),
            ]
        );
    }

    #[test]
    fn an_id_without_brackets_carries_no_parameters() {
        let (base, params) = parse_params("auto-smart");

        assert_eq!(base, "auto-smart");
        assert!(params.is_empty());
    }

    #[test]
    fn an_unclosed_bracket_is_no_parameter_list() {
        let (base, params) = parse_params("broken[context=256k");

        assert_eq!(base, "broken[context=256k");
        assert!(params.is_empty());
    }

    #[test]
    fn the_parameter_overview_collects_every_value_in_first_order() {
        let overview = parameter_overview(&[
            ("grok-4.7[context=256k,reasoning_effort=high]", ""),
            ("gpt-5.6[context=272k,reasoning_effort=medium]", ""),
            ("m-1", ""),
        ]);

        assert_eq!(
            overview,
            vec![
                (
                    "context".to_owned(),
                    vec!["256k".to_owned(), "272k".to_owned()]
                ),
                (
                    "reasoning_effort".to_owned(),
                    vec!["high".to_owned(), "medium".to_owned()]
                ),
            ]
        );
    }

    #[test]
    fn the_parameter_overview_lists_one_line_per_parameter() {
        let lines = parameters_list(&[
            (
                "context".to_owned(),
                vec!["256k".to_owned(), "272k".to_owned()],
            ),
            ("fast".to_owned(), vec!["false".to_owned()]),
        ]);

        assert_eq!(
            lines,
            vec![
                "  - `context`: seen with `256k`, `272k`",
                "  - `fast`: seen with `false`",
            ]
        );
    }

    #[test]
    fn models_without_parameters_carry_no_overview() {
        assert!(parameter_overview(&[("m-1", "Model One")]).is_empty());
    }

    #[test]
    fn every_model_is_a_list_entry_with_its_name() {
        let lines = models_list(
            &[
                ("m", "Model One"),
                ("long/value-id", "Model Two"),
                ("x", "Model Three"),
            ],
            "m",
        );

        assert_eq!(
            lines,
            vec![
                "  - `m` — Model One *(current)*",
                "  - `long/value-id` — Model Two",
                "  - `x` — Model Three",
            ]
        );
    }

    #[test]
    fn a_menu_without_the_current_value_marks_nothing() {
        let lines = models_list(&[("m-1", "Model One")], "");

        assert_eq!(lines, vec!["  - `m-1` — Model One"]);
    }

    #[test]
    fn an_empty_menu_prints_nothing() {
        assert!(models_list(&[], "").is_empty());
    }
}
