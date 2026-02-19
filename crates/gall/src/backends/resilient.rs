use crate::error::{Error, Result};
use crate::trunk::{Trunk, TrunkCapabilities};
use std::sync::atomic::{AtomicU32, AtomicU64, AtomicU8, Ordering};
use std::thread;
use std::time::{Duration, Instant};

/// Operational statistics for a [`ResilientTrunk`].
#[derive(Debug, Clone, serde::Serialize)]
pub struct ResilienceStats {
    pub circuit_state: CircuitBreakerState,
    pub consecutive_failures: u32,
    pub consecutive_successes: u32,
    pub total_retries: u64,
    pub total_fallbacks: u64,
    pub circuit_breaker_trips: u64,
    pub is_healthy: bool,
}

/// Strategy for computing retry delays.
#[derive(Debug, Clone)]
pub enum RetryStrategy {
    /// Same delay between every attempt.
    Fixed { interval: Duration },
    /// Exponential backoff with a multiplier and ceiling.
    Exponential {
        initial_backoff: Duration,
        max_backoff: Duration,
        multiplier: f64,
    },
    /// Linearly increasing delay.
    Linear {
        initial_backoff: Duration,
        increment: Duration,
        max_backoff: Duration,
    },
}

impl RetryStrategy {
    /// Compute the delay for the given attempt number (0-based).
    pub fn delay_for_attempt(&self, attempt: u32) -> Duration {
        match self {
            RetryStrategy::Fixed { interval } => *interval,
            RetryStrategy::Exponential {
                initial_backoff,
                max_backoff,
                multiplier,
            } => {
                let delay = initial_backoff.as_secs_f64() * multiplier.powi(attempt as i32);
                Duration::from_secs_f64(delay.min(max_backoff.as_secs_f64()))
            }
            RetryStrategy::Linear {
                initial_backoff,
                increment,
                max_backoff,
            } => {
                let delay =
                    initial_backoff.as_secs_f64() + increment.as_secs_f64() * attempt as f64;
                Duration::from_secs_f64(delay.min(max_backoff.as_secs_f64()))
            }
        }
    }
}

/// Configuration for the resilient trunk's retry behaviour.
#[derive(Debug, Clone)]
pub struct RetryConfig {
    pub max_retries: u32,
    pub initial_backoff: Duration,
    pub max_backoff: Duration,
    pub backoff_multiplier: f64,
    pub strategy: Option<RetryStrategy>,
}

impl Default for RetryConfig {
    fn default() -> Self {
        Self {
            max_retries: 3,
            initial_backoff: Duration::from_millis(100),
            max_backoff: Duration::from_secs(5),
            backoff_multiplier: 2.0,
            strategy: None,
        }
    }
}

impl RetryConfig {
    /// Aggressive preset: 10 retries, exponential 50ms -> 2s, multiplier 1.5.
    pub fn aggressive() -> Self {
        Self {
            max_retries: 10,
            initial_backoff: Duration::from_millis(50),
            max_backoff: Duration::from_secs(2),
            backoff_multiplier: 1.5,
            strategy: Some(RetryStrategy::Exponential {
                initial_backoff: Duration::from_millis(50),
                max_backoff: Duration::from_secs(2),
                multiplier: 1.5,
            }),
        }
    }

    /// Conservative preset: 3 retries, exponential 1s -> 30s, multiplier 3.0.
    pub fn conservative() -> Self {
        Self {
            max_retries: 3,
            initial_backoff: Duration::from_secs(1),
            max_backoff: Duration::from_secs(30),
            backoff_multiplier: 3.0,
            strategy: Some(RetryStrategy::Exponential {
                initial_backoff: Duration::from_secs(1),
                max_backoff: Duration::from_secs(30),
                multiplier: 3.0,
            }),
        }
    }

    /// Quick preset: 2 retries, fixed 50ms interval.
    pub fn quick() -> Self {
        Self {
            max_retries: 2,
            initial_backoff: Duration::from_millis(50),
            max_backoff: Duration::from_millis(50),
            backoff_multiplier: 1.0,
            strategy: Some(RetryStrategy::Fixed {
                interval: Duration::from_millis(50),
            }),
        }
    }

    /// Set a custom retry strategy.
    pub fn with_strategy(mut self, strategy: RetryStrategy) -> Self {
        self.strategy = Some(strategy);
        self
    }
}

/// State of the circuit breaker.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[repr(u8)]
pub enum CircuitBreakerState {
    /// Normal operation — requests pass through.
    Closed = 0,
    /// Failing — requests are rejected immediately.
    Open = 1,
    /// Testing recovery — a limited number of probe requests are allowed.
    HalfOpen = 2,
}

impl CircuitBreakerState {
    fn from_u8(v: u8) -> Self {
        match v {
            0 => Self::Closed,
            1 => Self::Open,
            2 => Self::HalfOpen,
            _ => Self::Closed,
        }
    }
}

/// Configuration for the circuit breaker.
#[derive(Debug, Clone)]
pub struct CircuitBreakerConfig {
    /// Number of consecutive failures before the circuit opens.
    pub failure_threshold: u32,
    /// Duration the circuit stays open before transitioning to half-open.
    pub cooldown: Duration,
    /// Number of consecutive successes in half-open state to close the circuit.
    pub probe_count: u32,
}

impl Default for CircuitBreakerConfig {
    fn default() -> Self {
        Self {
            failure_threshold: 5,
            cooldown: Duration::from_secs(30),
            probe_count: 2,
        }
    }
}

/// Wraps a [`Trunk`] with exponential-backoff retry logic and a circuit breaker.
///
/// Failed operations are retried up to `max_retries` times with
/// increasing sleep durations between attempts. When consecutive failures
/// exceed the circuit breaker threshold, further requests are rejected
/// immediately until a cooldown period elapses.
pub struct ResilientTrunk {
    inner: Box<dyn Trunk>,
    fallback: Option<Box<dyn Trunk>>,
    config: RetryConfig,
    cb_config: CircuitBreakerConfig,
    cb_state: AtomicU8,
    consecutive_failures: AtomicU32,
    consecutive_successes: AtomicU32,
    opened_at: parking_lot::Mutex<Option<Instant>>,
    total_retries: AtomicU64,
    total_fallbacks: AtomicU64,
    circuit_breaker_trips: AtomicU64,
}

impl ResilientTrunk {
    pub fn new(inner: impl Trunk + 'static) -> Self {
        Self {
            inner: Box::new(inner),
            fallback: None,
            config: RetryConfig::default(),
            cb_config: CircuitBreakerConfig::default(),
            cb_state: AtomicU8::new(CircuitBreakerState::Closed as u8),
            consecutive_failures: AtomicU32::new(0),
            consecutive_successes: AtomicU32::new(0),
            opened_at: parking_lot::Mutex::new(None),
            total_retries: AtomicU64::new(0),
            total_fallbacks: AtomicU64::new(0),
            circuit_breaker_trips: AtomicU64::new(0),
        }
    }

    /// Create a `ResilientTrunk` from a pre-boxed trunk.
    pub fn new_boxed(inner: Box<dyn Trunk>) -> Self {
        Self {
            inner,
            fallback: None,
            config: RetryConfig::default(),
            cb_config: CircuitBreakerConfig::default(),
            cb_state: AtomicU8::new(CircuitBreakerState::Closed as u8),
            consecutive_failures: AtomicU32::new(0),
            consecutive_successes: AtomicU32::new(0),
            opened_at: parking_lot::Mutex::new(None),
            total_retries: AtomicU64::new(0),
            total_fallbacks: AtomicU64::new(0),
            circuit_breaker_trips: AtomicU64::new(0),
        }
    }

    /// Create a `ResilientTrunk` with aggressive retry settings.
    pub fn aggressive(inner: impl Trunk + 'static) -> Self {
        Self::new(inner).with_config(RetryConfig::aggressive())
    }

    /// Create a `ResilientTrunk` with conservative retry settings.
    pub fn conservative(inner: impl Trunk + 'static) -> Self {
        Self::new(inner).with_config(RetryConfig::conservative())
    }

    pub fn with_config(mut self, config: RetryConfig) -> Self {
        self.config = config;
        self
    }

    pub fn with_circuit_breaker(mut self, config: CircuitBreakerConfig) -> Self {
        self.cb_config = config;
        self
    }

    /// Set a fallback trunk used when the primary exhausts retries.
    pub fn with_fallback(mut self, fallback: impl Trunk + 'static) -> Self {
        self.fallback = Some(Box::new(fallback));
        self
    }

    /// Returns the current circuit breaker state.
    pub fn circuit_state(&self) -> CircuitBreakerState {
        CircuitBreakerState::from_u8(self.cb_state.load(Ordering::SeqCst))
    }

    /// Collect operational statistics.
    pub fn stats(&self) -> ResilienceStats {
        let state = self.circuit_state();
        ResilienceStats {
            circuit_state: state,
            consecutive_failures: self.consecutive_failures.load(Ordering::SeqCst),
            consecutive_successes: self.consecutive_successes.load(Ordering::SeqCst),
            total_retries: self.total_retries.load(Ordering::Relaxed),
            total_fallbacks: self.total_fallbacks.load(Ordering::Relaxed),
            circuit_breaker_trips: self.circuit_breaker_trips.load(Ordering::Relaxed),
            is_healthy: state == CircuitBreakerState::Closed,
        }
    }

    fn check_circuit(&self) -> Result<()> {
        let state = self.circuit_state();
        match state {
            CircuitBreakerState::Closed => Ok(()),
            CircuitBreakerState::HalfOpen => Ok(()),
            CircuitBreakerState::Open => {
                // Check if cooldown has elapsed → transition to HalfOpen
                let opened = self.opened_at.lock();
                if let Some(instant) = *opened {
                    if instant.elapsed() >= self.cb_config.cooldown {
                        drop(opened);
                        self.cb_state
                            .store(CircuitBreakerState::HalfOpen as u8, Ordering::SeqCst);
                        self.consecutive_successes.store(0, Ordering::SeqCst);
                        return Ok(());
                    }
                }
                Err(Error::storage(
                    "circuit breaker is open — request rejected".to_string(),
                ))
            }
        }
    }

    fn record_success(&self) {
        self.consecutive_failures.store(0, Ordering::SeqCst);
        let state = self.circuit_state();
        if state == CircuitBreakerState::HalfOpen {
            let prev = self.consecutive_successes.fetch_add(1, Ordering::SeqCst);
            if prev + 1 >= self.cb_config.probe_count {
                self.cb_state
                    .store(CircuitBreakerState::Closed as u8, Ordering::SeqCst);
                self.consecutive_successes.store(0, Ordering::SeqCst);
                *self.opened_at.lock() = None;
            }
        }
    }

    fn record_failure(&self) {
        self.consecutive_successes.store(0, Ordering::SeqCst);
        let state = self.circuit_state();
        match state {
            CircuitBreakerState::HalfOpen => {
                // Probe failed — reopen
                self.cb_state
                    .store(CircuitBreakerState::Open as u8, Ordering::SeqCst);
                *self.opened_at.lock() = Some(Instant::now());
                self.circuit_breaker_trips.fetch_add(1, Ordering::Relaxed);
            }
            CircuitBreakerState::Closed => {
                let prev = self.consecutive_failures.fetch_add(1, Ordering::SeqCst);
                if prev + 1 >= self.cb_config.failure_threshold {
                    self.cb_state
                        .store(CircuitBreakerState::Open as u8, Ordering::SeqCst);
                    *self.opened_at.lock() = Some(Instant::now());
                    self.circuit_breaker_trips.fetch_add(1, Ordering::Relaxed);
                }
            }
            CircuitBreakerState::Open => {}
        }
    }

    fn retry<F, R>(&self, op_name: &str, mut f: F) -> Result<R>
    where
        F: FnMut() -> Result<R>,
    {
        self.check_circuit()?;

        let mut backoff = self.config.initial_backoff;
        let mut last_err = None;

        for attempt in 0..=self.config.max_retries {
            match f() {
                Ok(val) => {
                    self.record_success();
                    return Ok(val);
                }
                Err(e) => {
                    last_err = Some(e);
                    if attempt < self.config.max_retries {
                        self.total_retries.fetch_add(1, Ordering::Relaxed);
                        let delay = match &self.config.strategy {
                            Some(strategy) => strategy.delay_for_attempt(attempt),
                            None => {
                                let d = backoff;
                                backoff = Duration::from_secs_f64(
                                    (backoff.as_secs_f64() * self.config.backoff_multiplier)
                                        .min(self.config.max_backoff.as_secs_f64()),
                                );
                                d
                            }
                        };
                        thread::sleep(delay);
                    }
                }
            }
        }

        self.record_failure();

        Err(Error::storage(format!(
            "{op_name} failed after {} retries: {}",
            self.config.max_retries,
            last_err.unwrap(),
        )))
    }
}

impl Trunk for ResilientTrunk {
    fn stash_bytes(&self, id: &str, bytes: &[u8]) -> Result<()> {
        let id = id.to_string();
        let bytes = bytes.to_vec();
        match self.retry("stash", || self.inner.stash_bytes(&id, &bytes)) {
            Ok(val) => Ok(val),
            Err(e) => match &self.fallback {
                Some(fb) => {
                    self.total_fallbacks.fetch_add(1, Ordering::Relaxed);
                    fb.stash_bytes(&id, &bytes)
                }
                None => Err(e),
            },
        }
    }

    fn crack_bytes(&self, id: &str) -> Result<Option<Vec<u8>>> {
        let id = id.to_string();
        match self.retry("crack", || self.inner.crack_bytes(&id)) {
            Ok(val) => Ok(val),
            Err(e) => match &self.fallback {
                Some(fb) => {
                    self.total_fallbacks.fetch_add(1, Ordering::Relaxed);
                    fb.crack_bytes(&id)
                }
                None => Err(e),
            },
        }
    }

    fn toss(&self, id: &str) -> Result<()> {
        let id = id.to_string();
        match self.retry("toss", || self.inner.toss(&id)) {
            Ok(val) => Ok(val),
            Err(e) => match &self.fallback {
                Some(fb) => {
                    self.total_fallbacks.fetch_add(1, Ordering::Relaxed);
                    fb.toss(&id)
                }
                None => Err(e),
            },
        }
    }

    fn list_ids(&self) -> Result<Vec<String>> {
        match self.retry("list_ids", || self.inner.list_ids()) {
            Ok(val) => Ok(val),
            Err(e) => match &self.fallback {
                Some(fb) => {
                    self.total_fallbacks.fetch_add(1, Ordering::Relaxed);
                    fb.list_ids()
                }
                None => Err(e),
            },
        }
    }

    fn crack_history_bytes(&self, id: &str) -> Result<Vec<Vec<u8>>> {
        let id = id.to_string();
        match self.retry("crack_history", || self.inner.crack_history_bytes(&id)) {
            Ok(val) => Ok(val),
            Err(e) => match &self.fallback {
                Some(fb) => {
                    self.total_fallbacks.fetch_add(1, Ordering::Relaxed);
                    fb.crack_history_bytes(&id)
                }
                None => Err(e),
            },
        }
    }

    fn capabilities(&self) -> TrunkCapabilities {
        let mut caps = self.inner.capabilities();
        caps.trunk_type = "resilient";
        caps
    }
}
