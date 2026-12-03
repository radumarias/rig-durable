//! `unforce_output_tool`, copied from rig-agent 0.47.2 (`src/agent/completion.rs`),
//! where it is crate-private (design note, section 2.4). The differential test keeps it
//! in step with Rig's driver.
//!
//! Copyright (c) 2024, Playgrounds Analytics Inc.
//!
//! Permission is hereby granted, free of charge, to any person obtaining a copy of this
//! software and associated documentation files (the "Software"), to deal in the Software
//! without restriction, including without limitation the rights to use, copy, modify,
//! merge, publish, distribute, sublicense, and/or sell copies of the Software, and to
//! permit persons to whom the Software is furnished to do so, subject to the following
//! conditions:
//!
//! The above copyright notice and this permission notice shall be included in all copies
//! or substantial portions of the Software.
//!
//! THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR IMPLIED,
//! INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY, FITNESS FOR A
//! PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE AUTHORS OR COPYRIGHT
//! HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY, WHETHER IN AN ACTION OF
//! CONTRACT, TORT OR OTHERWISE, ARISING FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE
//! OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.

use rig_agent::run::{OutputMode, RunSpec};
use rig_core::completion::ProviderCapabilities;
use rig_core::message::ToolChoice;

/// Rig's own structured-output flow (the extractor) forces its output tool.
/// For a model that rejects a forced tool choice, drop that force: use native
/// structured output where the wire composes it with tools, else keep the
/// output tool at `auto`, and say so in the preamble either way. A caller's
/// own forced choice outside that flow is left alone. Returns the spec
/// unforced, and whether the output tool was replaced by native output.
pub(crate) fn unforce_output_tool(
    spec: &RunSpec,
    capabilities: &ProviderCapabilities,
) -> Option<(RunSpec, bool)> {
    let name = spec.output_tool_name.as_deref()?;
    let forced = matches!(
        spec.tool_choice,
        Some(ToolChoice::Required | ToolChoice::Specific { .. })
    );
    if !capabilities.rejects_forced_tool_choice || !forced || spec.output_schema.is_none() {
        return None;
    }
    let mut spec = spec.clone();
    spec.tool_choice = None;
    let native = capabilities.composes_native_output_with_tools;
    let line = if native {
        format!(
            "The `{name}` tool is not available for this model. Reply with only the JSON \
             object you would have passed to it."
        )
    } else {
        format!("Call the `{name}` tool with your answer instead of replying in text.")
    };
    spec.preamble = Some(match spec.preamble.take() {
        Some(preamble) => format!("{preamble}\n\n{line}"),
        None => line,
    });
    if native {
        spec.output_mode = OutputMode::Native;
    }
    Some((spec, native))
}
