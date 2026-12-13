use rmcp::{
    ErrorData as McpError,
    model::{GetPromptResult, JsonObject, Prompt, PromptArgument, PromptMessage, Role},
};
use serde_json::Value;

/// Returns the 3 built-in agent memory workflow prompts.
pub fn prompt_definitions() -> Vec<Prompt> {
    vec![
        Prompt::new(
            "mindex_session_bootstrap",
            Some("Prime an agent's context window with relevant workspace decisions, pitfalls, open tasks, and associative history before planning."),
            Some(vec![
                PromptArgument::new("namespace")
                    .with_title("Domain Namespace")
                    .with_description("Target workspace/repo namespace (e.g. 'repo/mindex').")
                    .with_required(false),
                PromptArgument::new("fallback_namespaces")
                    .with_title("Fallback Namespaces")
                    .with_description(
                        "Optional comma-separated secondary scopes (defaults to 'user/preferences' when namespace is not under 'user').",
                    )
                    .with_required(false),
                PromptArgument::new("session_id")
                    .with_title("Session ID")
                    .with_description("Current agent session identifier.")
                    .with_required(false),
                PromptArgument::new("task_hint")
                    .with_title("Task Hint")
                    .with_description("Short summary of the immediate goal.")
                    .with_required(false),
            ]),
        )
        .with_title("Bootstrap Session Memory Context"),
        Prompt::new(
            "mindex_capture_policy",
            Some("Instructions for high-signal automatic and explicit memory capture during a coding or research session."),
            Some(vec![
                PromptArgument::new("namespace")
                    .with_title("Default Namespace")
                    .with_description("Default domain namespace for captured items.")
                    .with_required(false),
            ]),
        )
        .with_title("Memory Capture Hygiene Policy"),
        Prompt::new(
            "mindex_session_wrapup",
            Some("Distill completed session outcomes, decisions, pitfalls, and resolutions into immutable linked memories."),
            Some(vec![
                PromptArgument::new("session_id")
                    .with_title("Session ID")
                    .with_description("Session identifier to attach to final wrapup memories.")
                    .with_required(true),
                PromptArgument::new("git_oid")
                    .with_title("Git Commit/Branch")
                    .with_description("Optional git commit SHA or branch name created during the run.")
                    .with_required(false),
            ]),
        )
        .with_title("Session Memory Wrap-up"),
    ]
}

fn arg_str(args: Option<&JsonObject>, key: &str) -> Option<String> {
    args.and_then(|m| m.get(key))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

/// Resolves a prompt template by name and arguments.
pub fn get_prompt_by_name(
    name: &str,
    arguments: Option<&JsonObject>,
) -> Result<GetPromptResult, McpError> {
    match name {
        "mindex_session_bootstrap" => {
            let ns = arg_str(arguments, "namespace").unwrap_or_else(|| "default".to_owned());
            let sid = arg_str(arguments, "session_id").unwrap_or_else(|| "current".to_owned());
            let hint = arg_str(arguments, "task_hint").unwrap_or_else(|| "general work".to_owned());
            let fallbacks: Vec<String> = match arg_str(arguments, "fallback_namespaces") {
                Some(raw) => raw
                    .split(',')
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned)
                    .collect(),
                None if !ns.eq_ignore_ascii_case("user")
                    && !ns.to_ascii_lowercase().starts_with("user/") =>
                {
                    vec!["user/preferences".to_owned()]
                }
                None => Vec::new(),
            };
            let fallback_clause = if fallbacks.is_empty() {
                String::new()
            } else {
                let quoted = fallbacks
                    .iter()
                    .map(|f| format!("\"{f}\""))
                    .collect::<Vec<_>>()
                    .join(", ");
                format!(", fallback_namespaces=[{quoted}]")
            };
            let text = format!(
                "Before starting work, call `memory_context` with namespace=\"{ns}\", \
                 include_ancestors=true, use_scope_rules=true{fallback_clause}, \
                 session_id=\"{sid}\", task_hint=\"{hint}\", and max_tokens=1800. \
                 Prioritize active pitfalls, verified decisions, scope_qualifiers, and open tasks; \
                 use `memory_get` only on IDs whose full body or lineage is needed."
            );
            Ok(
                GetPromptResult::new(vec![PromptMessage::new_text(Role::User, text)])
                    .with_description("Bootstrap session context from associative memory index"),
            )
        }
        "mindex_capture_policy" => {
            let ns = arg_str(arguments, "namespace").unwrap_or_else(|| "default".to_owned());
            let text = format!(
                "Follow strict Memory Index hygiene under namespace prefix \"{ns}\":\n\
                 1. Keep summaries <= 280 bytes and bodies compact (prefer <= 2048 bytes); \
                 store bulk code/files via FileSpan, GitObject, or Uri references.\n\
                 2. Never persist secrets, tokens, or private keys.\n\
                 3. Use capture_mode=\"auto\" for background discoveries and capture_mode=\"explicit\" \
                 when the user explicitly instructs you to remember something.\n\
                 4. Memories are immutable: never rewrite history; use `memory_link` with \
                 `supersedes`, `retracts`, `resolves`, `refines`, `corroborates`, or `contradicts`."
            );
            Ok(
                GetPromptResult::new(vec![PromptMessage::new_text(Role::User, text)])
                    .with_description("Memory capture & epistemic hygiene guidelines"),
            )
        }
        "mindex_session_wrapup" => {
            let sid = arg_str(arguments, "session_id")
                .ok_or_else(|| McpError::invalid_params("session_id argument is required", None))?;
            let git_clause = match arg_str(arguments, "git_oid") {
                Some(oid) => format!(" Attach GitObject reference oid=\"{oid}\"."),
                None => String::new(),
            };
            let text = format!(
                "Wrap up session \"{sid}\" by calling `memory_remember` (up to 32 batched items, \
                 session_id=\"{sid}\") for verified facts, architectural decisions, non-obvious pitfalls, \
                 and a concise session_digest.{git_clause} Use `memory_link` to `resolves` any \
                 open tasks completed during this session or `supersedes` outdated memories."
            );
            Ok(
                GetPromptResult::new(vec![PromptMessage::new_text(Role::User, text)])
                    .with_description("Distill session outcomes into linked associative memories"),
            )
        }
        other => Err(McpError::invalid_params(
            format!("unknown prompt: {other}"),
            None,
        )),
    }
}
