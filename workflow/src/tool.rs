//! The tool vocabulary workflows speak: names, calls, results.
//!
//! Tools are identified by name only; how an invocation is transported to
//! an agent is not part of this crate.

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Tool {
    name: String,
}

impl Tool {
    pub fn new(name: impl Into<String>) -> Self {
        Self { name: name.into() }
    }

    pub fn name(&self) -> &str {
        &self.name
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ToolSet {
    tools: Vec<Tool>,
}

impl ToolSet {
    pub fn is_empty(&self) -> bool {
        self.tools.is_empty()
    }

    pub fn with(mut self, tool: Tool) -> Self {
        self.tools.push(tool);
        self
    }

    pub fn contains(&self, name: &str) -> bool {
        self.tools.iter().any(|tool| tool.name() == name)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ToolResult {
    tool: Tool,
    success: bool,
}

impl ToolResult {
    pub fn success(tool: Tool) -> Self {
        Self {
            tool,
            success: true,
        }
    }

    pub fn failure(tool: Tool) -> Self {
        Self {
            tool,
            success: false,
        }
    }

    pub fn tool(&self) -> &Tool {
        &self.tool
    }

    pub fn is_success(&self) -> bool {
        self.success
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ToolCall {
    tool: Tool,
    input: serde_json::Value,
}

impl ToolCall {
    pub fn new(tool: Tool, input: serde_json::Value) -> Self {
        Self { tool, input }
    }

    pub fn tool(&self) -> &Tool {
        &self.tool
    }

    pub fn input(&self) -> &serde_json::Value {
        &self.input
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ToolEvent {
    Call(ToolCall),
    Result(ToolResult),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CompletionTool(Tool);

impl CompletionTool {
    pub fn name(&self) -> &str {
        self.0.name()
    }
}

impl From<Tool> for CompletionTool {
    fn from(tool: Tool) -> Self {
        Self(tool)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_tool_is_its_name() {
        let tool = Tool::new("git_commit");
        assert_eq!(tool.name(), "git_commit");
    }

    #[test]
    fn a_tool_set_knows_its_members() {
        let tools = ToolSet::default().with(Tool::new("git_status"));

        assert!(!tools.is_empty());
        assert!(tools.contains("git_status"));
        assert!(!tools.contains("git_commit"));
    }

    #[test]
    fn an_empty_tool_set_contains_nothing() {
        let tools = ToolSet::default();

        assert!(tools.is_empty());
        assert!(!tools.contains("git_commit"));
    }

    #[test]
    fn a_result_carries_its_tool_and_outcome() {
        let success = ToolResult::success(Tool::new("git_commit"));
        let failure = ToolResult::failure(Tool::new("git_commit"));

        assert_eq!(success.tool().name(), "git_commit");
        assert!(success.is_success());
        assert!(!failure.is_success());
    }
}
