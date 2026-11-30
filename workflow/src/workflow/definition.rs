use crate::{CompletionTool, Tool, ToolSet};
use std::fmt;

/// A workflow's name: a static identifier that travels with the
/// definition, the runner's reports, and the viewer's tab keys.
///
/// A newtype so a workflow name cannot be confused with a tool name or
/// an arbitrary display string.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Hash)]
pub struct WorkflowName(&'static str);

impl WorkflowName {
    /// Names a workflow.
    #[must_use]
    pub const fn new(name: &'static str) -> Self {
        Self(name)
    }

    /// The name as a string slice.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        self.0
    }
}

impl fmt::Display for WorkflowName {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.0)
    }
}

impl From<&'static str> for WorkflowName {
    fn from(name: &'static str) -> Self {
        Self(name)
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct WorkflowDefinition {
    name: WorkflowName,
    entry_tool: Option<Tool>,
    tools: ToolSet,
    pub(super) completion_tool: Option<CompletionTool>,
}

impl WorkflowDefinition {
    pub fn named(mut self, name: impl Into<WorkflowName>) -> Self {
        self.name = name.into();
        self
    }

    pub fn entered_by(mut self, tool: Tool) -> Self {
        self.entry_tool = Some(tool);
        self
    }

    pub fn with_tools(mut self, tools: ToolSet) -> Self {
        self.tools = tools;
        self
    }

    pub fn completes_on_successful_tool(mut self, tool: Tool) -> Self {
        self.completion_tool = Some(tool.into());
        self
    }

    pub fn tools(&self) -> &ToolSet {
        &self.tools
    }

    pub fn name(&self) -> WorkflowName {
        self.name
    }

    pub fn entry_tool(&self) -> Option<&Tool> {
        self.entry_tool.as_ref()
    }

    pub fn exit_tool(&self) -> Option<&CompletionTool> {
        self.completion_tool.as_ref()
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WorkflowPrompt(String);

impl WorkflowPrompt {
    pub(super) fn new(prompt: String) -> Self {
        Self(prompt)
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn into_inner(self) -> String {
        self.0
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum WorkflowCompletionReason {
    ToolSucceeded { tool: CompletionTool },
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_definition_carries_its_contract() {
        let commit = Tool::new("git_commit");
        let definition = WorkflowDefinition::default()
            .named("commit-fix")
            .entered_by(Tool::new("git_commit_with_fix"))
            .with_tools(
                ToolSet::default()
                    .with(Tool::new("git_status"))
                    .with(commit.clone()),
            )
            .completes_on_successful_tool(commit.clone());

        assert_eq!(definition.name().as_str(), "commit-fix");
        assert_eq!(
            definition.entry_tool().map(Tool::name),
            Some("git_commit_with_fix")
        );
        assert_eq!(
            definition.exit_tool().map(CompletionTool::name),
            Some("git_commit")
        );
        assert!(definition.tools().contains("git_status"));
    }
}
