//! Scripted fake LLM and fake MCP server for tests.
//!
//! Both fakes run inside the test process on `127.0.0.1` with an ephemeral
//! port. They survive a restart of the process under test, so end-to-end
//! tests can kill core with `SIGKILL`, start it again, and inspect exactly
//! what the fakes observed.
//!
//! The LLM fake serves the OpenAI Chat Completions streaming format and
//! answers from a [`Script`] that sees the parsed conversation. The MCP fake
//! is a real `rmcp` Streamable HTTP server whose tools are registered by the
//! test.

mod gate;
mod llm;
mod mcp;
mod wait;

pub use gate::Gate;
pub use llm::{
    ChatMessage, ChatRequest, FakeLlm, ImagePart, ModelToolCall, Reply, Script, ToolCall,
    ToolResult, ToolSpec,
};
pub use mcp::{
    Execution, ExecutionOutcome, FakeMcp, ToolArguments, ToolBuilder, ToolContent, ToolHandler,
};
pub use wait::wait_until;
