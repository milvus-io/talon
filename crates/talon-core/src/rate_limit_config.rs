//! Metric limit values shared by configuration and enforcement.

use serde::{Deserialize, Serialize};

/// The default burst window, in seconds, when a limit does not set its own.
///
/// A ratio of 1.0 lets a namespace burst up to one second's worth of its sustained
/// rate before pacing takes over.
pub const DEFAULT_BURST_RATIO: f64 = 1.0;

fn default_burst_ratio() -> f64 {
    DEFAULT_BURST_RATIO
}

/// A single metric's sustained rate and relative burst allowance.
///
/// `rate` is the long-run ceiling in units per second. `burst_ratio` sizes the
/// burst *relative* to that rate: the largest instantaneous backlog admitted
/// before pacing is `rate * burst_ratio` units, i.e. `burst_ratio` seconds of
/// accumulation. It defaults to [`DEFAULT_BURST_RATIO`], so a config may set
/// only `rate`.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RateLimit {
    /// Sustained ceiling in units per second.
    pub rate: u64,
    /// Burst window in seconds: burst size is `rate * burst_ratio` units.
    #[serde(default = "default_burst_ratio")]
    pub burst_ratio: f64,
}

impl RateLimit {
    /// Construct a limit, returning an error for a non-positive rate or an
    /// invalid burst ratio (non-finite or not strictly positive).
    pub fn new(rate: u64, burst_ratio: f64) -> Result<Self, RateLimitError> {
        if rate == 0 {
            return Err(RateLimitError::ZeroRate);
        }
        if !burst_ratio.is_finite() || burst_ratio <= 0.0 {
            return Err(RateLimitError::InvalidBurstRatio(burst_ratio));
        }
        Ok(Self { rate, burst_ratio })
    }
}

/// Why a [`RateLimit`] is invalid.
#[derive(Debug, Clone, Copy, PartialEq, thiserror::Error)]
pub enum RateLimitError {
    /// The sustained rate was zero; use "no limit configured" instead.
    #[error("rate limit rate must be non-zero")]
    ZeroRate,
    /// The burst ratio was not a finite, strictly-positive number.
    #[error("rate limit burst_ratio must be finite and positive, got {0}")]
    InvalidBurstRatio(f64),
}

/// The per-metric limits applied to one namespace. A `None` leaves that metric
/// unlimited. Deserialized from a config table such as
/// `read_iops = { rate = 1000, burst_ratio = 2.0 }`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct MetricLimits {
    /// Admitted client read requests per second.
    pub read_iops: Option<RateLimit>,
    /// Read throughput (bytes per second served to the client).
    pub read_throughput: Option<RateLimit>,
}

impl MetricLimits {
    /// Whether any metric is limited.
    pub fn is_empty(&self) -> bool {
        self.read_iops.is_none() && self.read_throughput.is_none()
    }

    /// Validate every configured limit.
    pub fn validate(&self) -> Result<(), RateLimitError> {
        for limit in [self.read_iops, self.read_throughput].into_iter().flatten() {
            RateLimit::new(limit.rate, limit.burst_ratio)?;
        }
        Ok(())
    }
}
