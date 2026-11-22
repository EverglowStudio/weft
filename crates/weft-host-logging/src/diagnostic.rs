//! Portable error categories and bounded, payload-free diagnostic projections.
use std::{borrow::Cow, error::Error, io};
use weft_core::{ConnectError, ErrorCode, task::TaskFailures};

pub const MAX_ERROR_DEPTH: usize = 16;
pub const MAX_FIELD_BYTES: usize = 2048;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FfiErrorKind {
    InvalidArgument,
    NotFound,
    PermissionDenied,
    Unauthenticated,
    FailedPrecondition,
    Conflict,
    ResourceExhausted,
    DeadlineExceeded,
    Cancelled,
    Unavailable,
    Internal,
}

impl FfiErrorKind {
    pub fn name(self) -> &'static str {
        match self {
            Self::InvalidArgument => "InvalidArgument",
            Self::NotFound => "NotFound",
            Self::PermissionDenied => "PermissionDenied",
            Self::Unauthenticated => "Unauthenticated",
            Self::FailedPrecondition => "FailedPrecondition",
            Self::Conflict => "Conflict",
            Self::ResourceExhausted => "ResourceExhausted",
            Self::DeadlineExceeded => "DeadlineExceeded",
            Self::Cancelled => "Cancelled",
            Self::Unavailable => "Unavailable",
            Self::Internal => "Internal",
        }
    }
}

impl From<ConnectError> for FfiErrorKind {
    fn from(error: ConnectError) -> Self {
        Self::from(&error)
    }
}

impl From<&ConnectError> for FfiErrorKind {
    fn from(error: &ConnectError) -> Self {
        match error.code {
            ErrorCode::InvalidArgument | ErrorCode::OutOfRange => Self::InvalidArgument,
            ErrorCode::AlreadyExists | ErrorCode::Aborted => Self::Conflict,
            ErrorCode::NotFound => Self::NotFound,
            ErrorCode::PermissionDenied => Self::PermissionDenied,
            ErrorCode::Unauthenticated => Self::Unauthenticated,
            ErrorCode::FailedPrecondition => Self::FailedPrecondition,
            ErrorCode::ResourceExhausted => Self::ResourceExhausted,
            ErrorCode::DeadlineExceeded => Self::DeadlineExceeded,
            ErrorCode::Canceled => Self::Cancelled,
            ErrorCode::Unavailable => Self::Unavailable,
            _ => Self::Internal,
        }
    }
}

pub enum MessageMatch<'a> {
    Exact(&'a str),
    Prefix(&'a str),
    HttpStatus {
        prefix: &'a str,
        server_errors_only: bool,
    },
}

/// Rules are supplied by the provider registration, scoped to that provider.
/// Only the finite registered label and an optional three-digit status can leave this boundary.
pub struct ProviderRule<'a> {
    pub code: &'a str,
    pub message: MessageMatch<'a>,
    pub label: &'a str,
}

impl ProviderRule<'_> {
    fn classify(&self, error: &ConnectError) -> Option<String> {
        if error.code.as_str() != self.code
            || self.label.is_empty()
            || self.label.len() > 128
            || !self
                .label
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b"._/-".contains(&b))
        {
            return None;
        }
        let message = error.message.as_deref()?;
        match self.message {
            MessageMatch::Exact(exact) if message == exact => Some(self.label.into()),
            MessageMatch::Prefix(prefix) if !prefix.is_empty() && message.starts_with(prefix) => {
                Some(self.label.into())
            }
            MessageMatch::HttpStatus {
                prefix,
                server_errors_only,
            } => {
                let status = message.strip_prefix(prefix)?;
                if !matches!(status.as_bytes(), [b'1'..=b'5', b'0'..=b'9', b'0'..=b'9']) {
                    return None;
                }
                if !server_errors_only {
                    return Some(self.label.into());
                }
                status
                    .starts_with('5')
                    .then(|| format!("{}_{status}", self.label))
            }
            _ => None,
        }
    }
}

/// A domain classifier can redirect a wrapper to its typed source or supply
/// independent business and cleanup branches. Labels must come from its schema.
pub enum Step<N> {
    Leaf(Cow<'static, str>),
    Next(N),
    Label(String, N),
    Pair(N, &'static str, N),
}

#[derive(Default, Debug)]
pub struct Diagnostic {
    pub primary: String,
    pub cleanup: String,
    pub truncated: bool,
}

impl Diagnostic {
    pub fn project<N>(root: N, step: impl Fn(N) -> Step<N>) -> Self {
        let mut value = Self::default();
        let mut nodes = vec![(root, None, String::new(), 0)];
        let mut remaining = MAX_ERROR_DEPTH;
        while let Some((node, branch, mut prefix, reserved)) = nodes.pop() {
            let next = if remaining <= reserved {
                value.truncated = true;
                if branch.is_none() {
                    prefix.clear();
                }
                Step::Leaf("diagnostic.truncated".into())
            } else {
                remaining -= 1;
                step(node)
            };
            match next {
                Step::Next(next) => nodes.push((next, branch, prefix, reserved)),
                Step::Label(label, next) => {
                    if prefix.len() + label.len() <= MAX_FIELD_BYTES {
                        nodes.push((next, branch, prefix + &label, reserved));
                    } else {
                        value.truncated = true;
                    }
                }
                Step::Pair(business, layer, cleanup) => {
                    // Visit business first to retain domain cause ordering,
                    // reserving a classification step for each pending cleanup.
                    nodes.push((cleanup, Some(layer), String::new(), reserved));
                    nodes.push((business, branch, prefix, reserved + 1));
                }
                Step::Leaf(label) => {
                    let field = match branch {
                        Some(_) => &mut value.cleanup,
                        None => &mut value.primary,
                    };
                    let layer = branch.unwrap_or_default();
                    let separators = usize::from(branch.is_some()) + usize::from(!field.is_empty());
                    if field.len() + layer.len() + separators + prefix.len() + label.len()
                        > MAX_FIELD_BYTES
                    {
                        value.truncated = true;
                        continue;
                    }
                    if !field.is_empty() {
                        field.push(';');
                    }
                    if branch.is_some() {
                        field.push_str(layer);
                        field.push('=');
                    }
                    field.push_str(&prefix);
                    field.push_str(&label);
                }
            }
        }
        if value.primary.is_empty() {
            value.primary = "diagnostic.truncated".into();
        }
        value
    }

    /// Never calls Display or Debug on the original error. Arbitrary messages
    /// are examined only by a provider's explicitly registered match rules.
    pub fn classify(error: &(dyn Error + 'static), rules: &[ProviderRule<'_>]) -> Self {
        Self::classify_with(error, rules, |_| None)
    }

    pub fn classify_with<'a>(
        error: &'a (dyn Error + 'static),
        rules: &[ProviderRule<'_>],
        domain: impl Fn(&'a (dyn Error + 'static)) -> Option<Step<&'a (dyn Error + 'static)>>,
    ) -> Self {
        Self::project(error, |node| {
            if let Some(step) = domain(node) {
                return step;
            }
            if let Some(failures) = node.downcast_ref::<TaskFailures>() {
                return Step::Pair(&failures.business, "task", &failures.cleanup);
            }
            if let Some(error) = node.downcast_ref::<ConnectError>() {
                // The wrapper repeats the original business code and message.
                // Classify the two original causes, including any provider tags.
                if let Some(pair) = error.source().filter(|source| source.is::<TaskFailures>()) {
                    return Step::Next(pair);
                }
                if let Some(label) = rules.iter().find_map(|rule| rule.classify(error)) {
                    return Step::Leaf(label.into());
                }
                let code = error.code.as_str();
                return match error.source() {
                    Some(source) => Step::Label(format!("connect/{code}:"), source),
                    None => Step::Leaf(format!("connect/{code}").into()),
                };
            }
            if let Some(error) = node.downcast_ref::<io::Error>() {
                return Step::Leaf(format!("io/{:?}", error.kind()).into());
            }
            node.source().map_or(Step::Leaf("error".into()), Step::Next)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn private_messages_never_reach_either_branch_and_both_share_one_budget() {
        let private = "https://private.invalid/?token=secret";
        let error = ConnectError::invalid_argument(private);
        let diagnostic = Diagnostic::classify(&error, &[]);
        assert_eq!(diagnostic.primary, "connect/invalid_argument");
        let rules = [ProviderRule {
            code: "invalid_argument",
            message: MessageMatch::Exact(private),
            label: "adapter.invalid",
        }];
        assert_eq!(
            Diagnostic::classify(&error, &rules).primary,
            "adapter.invalid"
        );
        let exhausted = Diagnostic::project(0, |i| {
            if i == 0 {
                Step::Pair(1, "cleanup", 1)
            } else {
                Step::Next(i + 1)
            }
        });
        assert!(exhausted.truncated);
        assert_eq!(exhausted.cleanup, "cleanup=diagnostic.truncated");
        let mut long = ConnectError::invalid_argument(private);
        for _ in 0..MAX_ERROR_DEPTH {
            long = ConnectError::invalid_argument(private).with_source(long);
        }
        let paired = TaskFailures::combine(long, ConnectError::unavailable(private));
        let bounded = Diagnostic::classify(&paired, &[]);
        assert!(bounded.truncated);
        assert_eq!(bounded.primary, "diagnostic.truncated");
        assert_eq!(bounded.cleanup, "task=connect/unavailable");
        assert!(!bounded.primary.contains(private));
        let nested = Diagnostic::project(0, |i| match i {
            0 => Step::Pair(1, "outer", 5),
            1 => Step::Pair(2, "inner", 3),
            3 => Step::Next(4),
            _ => Step::Leaf(format!("cause{i}").into()),
        });
        assert_eq!(nested.primary, "cause2");
        assert_eq!(nested.cleanup, "inner=cause4;outer=cause5");
        let split = Diagnostic::project(0, |i| match i {
            0 => Step::Pair(1, "cleanup", 2),
            1 => Step::Leaf("business.failed".into()),
            _ => Step::Leaf("cleanup.failed".into()),
        });
        assert_eq!(
            (split.primary.as_str(), split.cleanup.as_str()),
            ("business.failed", "cleanup=cleanup.failed")
        );
    }
}
