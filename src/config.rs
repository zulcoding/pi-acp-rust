//! Runtime configuration: env-driven, validated loudly at startup.

use std::fmt;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApprovalScope {
    Off,
    Mutating,
    All,
}

impl ApprovalScope {
    pub fn parse(s: &str) -> Result<Self, String> {
        match s.trim().to_ascii_lowercase().as_str() {
            "off" => Ok(Self::Off),
            "mutating" => Ok(Self::Mutating),
            "all" => Ok(Self::All),
            other => Err(format!(
                "invalid approval scope {other:?}: expected off|mutating|all"
            )),
        }
    }
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::Mutating => "mutating",
            Self::All => "all",
        }
    }
}

/// Tools that never mutate anything; gated only under `all`.
#[cfg(test)]
pub const READ_ONLY_TOOLS: &[&str] = &["read", "grep", "find", "ls", "glob", "search"];

#[cfg(test)]
pub fn tool_needs_permission(scope: ApprovalScope, tool: &str) -> bool {
    match scope {
        ApprovalScope::Off => false,
        ApprovalScope::All => true,
        // Unknown tools are treated as mutating: fail closed.
        ApprovalScope::Mutating => !READ_ONLY_TOOLS.contains(&tool),
    }
}

/// pi thinking levels, low to high. ACP session modes mirror these.
pub const THINKING_LEVELS: &[&str] = &["off", "minimal", "low", "medium", "high", "xhigh", "max"];

pub fn validate_thinking(level: &str) -> Result<&'static str, String> {
    THINKING_LEVELS
        .iter()
        .copied()
        .find(|l| *l == level)
        .ok_or_else(|| {
            format!(
                "invalid thinking level {level:?}: expected one of {}",
                THINKING_LEVELS.join("|")
            )
        })
}

#[derive(Debug, Clone)]
pub struct Config {
    pub pi_bin: String,
    pub approval: ApprovalScope,
    /// Hard context cap reported as usage_update.size when the model's own
    /// window is larger/unknown. Default 272_000 (our fleet cap).
    pub context_cap: u64,
    pub model: Option<String>,
    pub thinking: Option<&'static str>,
}

impl fmt::Display for Config {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "pi_bin={} approval={} context_cap={} model={:?} thinking={:?}",
            self.pi_bin,
            self.approval.as_str(),
            self.context_cap,
            self.model,
            self.thinking
        )
    }
}

impl Config {
    pub fn from_env() -> Result<Self, String> {
        let approval = match std::env::var("PI_ACP_RUST_APPROVAL") {
            Ok(v) if !v.is_empty() => ApprovalScope::parse(&v)?,
            _ => ApprovalScope::Mutating,
        };
        let context_cap = match std::env::var("PI_ACP_RUST_CONTEXT_CAP") {
            Ok(v) if !v.is_empty() => v
                .parse::<u64>()
                .map_err(|_| format!("invalid PI_ACP_RUST_CONTEXT_CAP {v:?}: expected integer"))?,
            _ => 272_000,
        };
        if context_cap == 0 {
            return Err("PI_ACP_RUST_CONTEXT_CAP must be > 0".into());
        }
        let thinking = match std::env::var("PI_ACP_RUST_THINKING") {
            Ok(v) if !v.is_empty() => Some(validate_thinking(&v)?),
            _ => None,
        };
        Ok(Self {
            pi_bin: std::env::var("PI_ACP_RUST_PI_BIN")
                .ok()
                .filter(|v| !v.is_empty())
                .unwrap_or_else(|| "pi".into()),
            approval,
            context_cap,
            model: std::env::var("PI_ACP_RUST_MODEL")
                .ok()
                .filter(|v| !v.is_empty()),
            thinking,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn approval_parse_and_default_scope() {
        assert_eq!(ApprovalScope::parse("off").unwrap(), ApprovalScope::Off);
        assert_eq!(ApprovalScope::parse("ALL").unwrap(), ApprovalScope::All);
        assert!(ApprovalScope::parse("sometimes").is_err());
    }

    #[test]
    fn mutating_gates_writes_not_reads_and_unknown_fails_closed() {
        assert!(!tool_needs_permission(ApprovalScope::Mutating, "read"));
        assert!(tool_needs_permission(ApprovalScope::Mutating, "bash"));
        assert!(tool_needs_permission(
            ApprovalScope::Mutating,
            "some_new_tool"
        ));
        assert!(!tool_needs_permission(ApprovalScope::Off, "bash"));
        assert!(tool_needs_permission(ApprovalScope::All, "read"));
    }

    #[test]
    fn thinking_levels_off_to_max() {
        assert_eq!(validate_thinking("off").unwrap(), "off");
        assert_eq!(validate_thinking("max").unwrap(), "max");
        assert!(validate_thinking("turbo").is_err());
    }
}
