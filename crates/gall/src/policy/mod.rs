pub mod bytes_policy;
pub mod tags;
pub mod ttl;

use crate::error::Result;
use crate::middleware::TypedMiddleware;
use chrono::Utc;
use parking_lot::RwLock;

/// Context passed to policy rules for role-based access control.
#[derive(Debug, Clone, Default)]
pub struct PolicyContext {
    /// The role of the principal performing the operation.
    pub role: Option<String>,
}

impl PolicyContext {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_role(mut self, role: impl Into<String>) -> Self {
        self.role = Some(role.into());
        self
    }
}

/// Action a policy rule can prescribe.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PolicyAction {
    /// Allow the operation.
    Allow,
    /// Deny the operation.
    Deny,
    /// Redact sensitive fields (for reads).
    Redact,
}

/// A violation recorded by a policy rule.
#[derive(Debug, Clone)]
pub struct PolicyViolation {
    pub rule_name: String,
    pub message: String,
    pub action: PolicyAction,
}

/// The result of evaluating a policy rule.
#[derive(Debug, Clone)]
pub struct PolicyDecision {
    pub action: PolicyAction,
    pub violations: Vec<PolicyViolation>,
}

impl PolicyDecision {
    pub fn allow() -> Self {
        Self {
            action: PolicyAction::Allow,
            violations: Vec::new(),
        }
    }

    pub fn deny(violation: PolicyViolation) -> Self {
        Self {
            action: PolicyAction::Deny,
            violations: vec![violation],
        }
    }

    pub fn is_allowed(&self) -> bool {
        self.action == PolicyAction::Allow
    }
}

/// A single policy rule evaluated during stash/crack.
pub trait PolicyRule<T>: Send + Sync {
    fn name(&self) -> &str;

    /// Called before stash. Return `Err` to reject the write.
    fn check_stash(&self, _id: &str, _item: &T) -> Result<()> {
        Ok(())
    }

    /// Called after crack. Return `Err` to reject the read.
    fn check_crack(&self, _id: &str, _item: &T) -> Result<()> {
        Ok(())
    }

    /// Context-aware evaluation for stash. Defaults to delegating to `check_stash`.
    fn evaluate_stash(&self, id: &str, item: &T, _ctx: &PolicyContext) -> PolicyDecision {
        match self.check_stash(id, item) {
            Ok(()) => PolicyDecision::allow(),
            Err(e) => PolicyDecision::deny(PolicyViolation {
                rule_name: self.name().to_string(),
                message: e.to_string(),
                action: PolicyAction::Deny,
            }),
        }
    }

    /// Context-aware evaluation for crack. Defaults to delegating to `check_crack`.
    fn evaluate_crack(&self, id: &str, item: &T, _ctx: &PolicyContext) -> PolicyDecision {
        match self.check_crack(id, item) {
            Ok(()) => PolicyDecision::allow(),
            Err(e) => PolicyDecision::deny(PolicyViolation {
                rule_name: self.name().to_string(),
                message: e.to_string(),
                action: PolicyAction::Deny,
            }),
        }
    }
}

/// A redaction rule that can transform data to strip sensitive fields.
pub trait RedactionRule<T>: Send + Sync {
    fn name(&self) -> &str;
    /// Return `Some(redacted)` to replace the item, or `None` for no change.
    fn redact(&self, id: &str, item: &T) -> Option<T>;
}

/// A record of a policy violation.
#[derive(Debug, Clone)]
pub struct ViolationRecord {
    pub id: String,
    pub rule_name: String,
    pub message: String,
    pub action: PolicyAction,
    pub timestamp: chrono::DateTime<Utc>,
}

/// Capped ring-buffer of policy violations.
pub struct ViolationLog {
    records: RwLock<Vec<ViolationRecord>>,
    max_records: usize,
}

impl std::fmt::Debug for ViolationLog {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ViolationLog")
            .field("len", &self.records.read().len())
            .field("max_records", &self.max_records)
            .finish()
    }
}

impl ViolationLog {
    pub fn new(max_records: usize) -> Self {
        Self {
            records: RwLock::new(Vec::new()),
            max_records,
        }
    }

    /// Record a violation. Oldest records are evicted when capacity is reached.
    pub fn record(&self, record: ViolationRecord) {
        let mut records = self.records.write();
        if records.len() >= self.max_records {
            records.remove(0);
        }
        records.push(record);
    }

    pub fn len(&self) -> usize {
        self.records.read().len()
    }

    pub fn is_empty(&self) -> bool {
        self.records.read().is_empty()
    }

    pub fn all(&self) -> Vec<ViolationRecord> {
        self.records.read().clone()
    }

    /// Return violations for a specific document ID.
    pub fn for_id(&self, id: &str) -> Vec<ViolationRecord> {
        self.records
            .read()
            .iter()
            .filter(|r| r.id == id)
            .cloned()
            .collect()
    }

    pub fn clear(&self) {
        self.records.write().clear();
    }
}

/// A [`TypedMiddleware`] that evaluates a set of [`PolicyRule`]s.
pub struct PolicyEngine<T> {
    rules: Vec<Box<dyn PolicyRule<T>>>,
    redaction_rules: Vec<Box<dyn RedactionRule<T>>>,
    context: PolicyContext,
}

impl<T> PolicyEngine<T> {
    pub fn new() -> Self {
        Self {
            rules: Vec::new(),
            redaction_rules: Vec::new(),
            context: PolicyContext::default(),
        }
    }

    pub fn add_rule(&mut self, rule: impl PolicyRule<T> + 'static) {
        self.rules.push(Box::new(rule));
    }

    /// Add a redaction rule to the engine.
    pub fn add_redaction_rule(&mut self, rule: impl RedactionRule<T> + 'static) {
        self.redaction_rules.push(Box::new(rule));
    }

    pub fn rule_count(&self) -> usize {
        self.rules.len()
    }

    /// Set the policy context (role, etc.) for all evaluations.
    pub fn set_context(&mut self, ctx: PolicyContext) {
        self.context = ctx;
    }

    /// Evaluate all rules in context-aware mode and collect decisions.
    pub fn evaluate_stash(&self, id: &str, item: &T) -> Vec<PolicyDecision> {
        self.rules
            .iter()
            .map(|rule| rule.evaluate_stash(id, item, &self.context))
            .collect()
    }

    /// Evaluate all rules in context-aware mode for crack.
    pub fn evaluate_crack(&self, id: &str, item: &T) -> Vec<PolicyDecision> {
        self.rules
            .iter()
            .map(|rule| rule.evaluate_crack(id, item, &self.context))
            .collect()
    }

    /// Apply all redaction rules in order. Returns `Some(redacted)` if any
    /// rule transformed the item, or `None` if no changes were made.
    pub fn evaluate_and_redact(&self, id: &str, item: &T) -> Option<T> {
        let mut current: Option<T> = None;
        for rule in &self.redaction_rules {
            let target = current.as_ref().unwrap_or(item);
            if let Some(redacted) = rule.redact(id, target) {
                current = Some(redacted);
            }
        }
        current
    }
}

impl<T> Default for PolicyEngine<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T: Send + Sync + 'static> TypedMiddleware<T> for PolicyEngine<T> {
    fn name(&self) -> &str {
        "policy_engine"
    }

    fn before_stash(&self, id: &str, item: &T) -> Result<()> {
        for rule in &self.rules {
            rule.check_stash(id, item)?;
        }
        Ok(())
    }

    fn after_crack(&self, id: &str, item: &T) -> Result<()> {
        for rule in &self.rules {
            rule.check_crack(id, item)?;
        }
        Ok(())
    }
}
