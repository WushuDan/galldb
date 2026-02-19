use crate::error::{Error, Result};
use crate::policy::{PolicyAction, PolicyContext, PolicyDecision, PolicyRule, PolicyViolation};
use std::collections::HashSet;

/// Trait for document types that carry access-control tags.
pub trait PolicyTaggable {
    fn tags(&self) -> &[String];
}

/// Allow stash/crack only when the document carries at least one of
/// the required tags. When `allowed_roles` is set, the caller's role
/// (from `PolicyContext`) must be in the set.
pub struct TagAccessRule {
    required_tags: HashSet<String>,
    allowed_roles: HashSet<String>,
    denied_roles: HashSet<String>,
}

impl TagAccessRule {
    pub fn new(required: impl IntoIterator<Item = impl Into<String>>) -> Self {
        Self {
            required_tags: required.into_iter().map(Into::into).collect(),
            allowed_roles: HashSet::new(),
            denied_roles: HashSet::new(),
        }
    }

    /// Only these roles are permitted. If empty, all roles are allowed.
    pub fn with_allowed_roles(
        mut self,
        roles: impl IntoIterator<Item = impl Into<String>>,
    ) -> Self {
        self.allowed_roles = roles.into_iter().map(Into::into).collect();
        self
    }

    /// These roles are explicitly denied.
    pub fn with_denied_roles(mut self, roles: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.denied_roles = roles.into_iter().map(Into::into).collect();
        self
    }

    fn check(&self, id: &str, tags: &[String]) -> Result<()> {
        if self.required_tags.is_empty() {
            return Ok(());
        }
        let has_any = tags.iter().any(|t| self.required_tags.contains(t));
        if !has_any {
            return Err(Error::middleware(format!(
                "document '{id}' missing required tag (need one of {:?})",
                self.required_tags,
            )));
        }
        Ok(())
    }

    fn check_role(&self, id: &str, ctx: &PolicyContext) -> Option<PolicyViolation> {
        if let Some(ref role) = ctx.role {
            if self.denied_roles.contains(role) {
                return Some(PolicyViolation {
                    rule_name: "tag_access".to_string(),
                    message: format!("role '{role}' is denied access to '{id}'"),
                    action: PolicyAction::Deny,
                });
            }
            if !self.allowed_roles.is_empty() && !self.allowed_roles.contains(role) {
                return Some(PolicyViolation {
                    rule_name: "tag_access".to_string(),
                    message: format!("role '{role}' is not in allowed roles for '{id}'"),
                    action: PolicyAction::Deny,
                });
            }
        }
        None
    }
}

impl<T: PolicyTaggable + Send + Sync + 'static> PolicyRule<T> for TagAccessRule {
    fn name(&self) -> &str {
        "tag_access"
    }

    fn check_stash(&self, id: &str, item: &T) -> Result<()> {
        self.check(id, item.tags())
    }

    fn check_crack(&self, id: &str, item: &T) -> Result<()> {
        self.check(id, item.tags())
    }

    fn evaluate_stash(&self, id: &str, item: &T, ctx: &PolicyContext) -> PolicyDecision {
        if let Some(v) = self.check_role(id, ctx) {
            return PolicyDecision::deny(v);
        }
        match self.check(id, item.tags()) {
            Ok(()) => PolicyDecision::allow(),
            Err(e) => PolicyDecision::deny(PolicyViolation {
                rule_name: "tag_access".to_string(),
                message: e.to_string(),
                action: PolicyAction::Deny,
            }),
        }
    }

    fn evaluate_crack(&self, id: &str, item: &T, ctx: &PolicyContext) -> PolicyDecision {
        if let Some(v) = self.check_role(id, ctx) {
            return PolicyDecision::deny(v);
        }
        match self.check(id, item.tags()) {
            Ok(()) => PolicyDecision::allow(),
            Err(e) => PolicyDecision::deny(PolicyViolation {
                rule_name: "tag_access".to_string(),
                message: e.to_string(),
                action: PolicyAction::Deny,
            }),
        }
    }
}
