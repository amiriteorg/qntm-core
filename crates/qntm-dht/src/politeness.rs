//! The politeness budget (ADR-0002).
//!
//! Crawlers are polite by construction: every outgoing DHT query shares one
//! pacer, metadata fetches are bounded by a concurrency cap, and the compiled-in
//! ceilings reject configurations above the aggressive self-host setting.

use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Highest packet rate any budget may configure (aggressive, opt-in self-host).
pub const MAX_PACKETS_PER_SEC: u32 = 200;
/// Highest concurrent BEP 9 metadata fetch count any budget may configure.
pub const MAX_CONCURRENT_METADATA: usize = 64;

/// Named politeness presets from ADR-0002.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PolitenessSetting {
    Gentle,
    Normal,
    Aggressive,
}

/// A validated budget for one acquisition worker.
///
/// Fields are public so tests and operators can inspect them, but they should
/// be constructed through the presets. [`PolitenessBudget::validate`] enforces
/// the compiled-in ceilings before any socket is opened.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct PolitenessBudget {
    pub setting: PolitenessSetting,
    pub max_packets_per_sec: u32,
    pub max_concurrent_metadata: usize,
}

impl Default for PolitenessBudget {
    fn default() -> Self {
        Self::gentle()
    }
}

impl PolitenessBudget {
    /// Default public-instance budget: ≤20 DHT packets/s, ≤8 metadata fetches.
    pub const fn gentle() -> Self {
        Self { setting: PolitenessSetting::Gentle, max_packets_per_sec: 20, max_concurrent_metadata: 8 }
    }

    /// Normal self-host budget: ≤75 DHT packets/s, ≤24 metadata fetches.
    pub const fn normal() -> Self {
        Self { setting: PolitenessSetting::Normal, max_packets_per_sec: 75, max_concurrent_metadata: 24 }
    }

    /// Aggressive opt-in self-host budget: ≤200 packets/s, ≤64 fetches.
    pub const fn aggressive() -> Self {
        Self { setting: PolitenessSetting::Aggressive, max_packets_per_sec: 200, max_concurrent_metadata: 64 }
    }

    pub const fn for_setting(setting: PolitenessSetting) -> Self {
        match setting {
            PolitenessSetting::Gentle => Self::gentle(),
            PolitenessSetting::Normal => Self::normal(),
            PolitenessSetting::Aggressive => Self::aggressive(),
        }
    }

    /// Reject zero values and any configuration above the compiled-in ceilings.
    pub fn validate(&self) -> Result<(), PolitenessError> {
        if self.max_packets_per_sec == 0 || self.max_packets_per_sec > MAX_PACKETS_PER_SEC {
            return Err(PolitenessError::PacketsPerSec { value: self.max_packets_per_sec, max: MAX_PACKETS_PER_SEC });
        }
        if self.max_concurrent_metadata == 0 || self.max_concurrent_metadata > MAX_CONCURRENT_METADATA {
            return Err(PolitenessError::ConcurrentMetadata {
                value: self.max_concurrent_metadata,
                max: MAX_CONCURRENT_METADATA,
            });
        }
        Ok(())
    }
}

/// Action a watchdog takes after assessing a recent traffic window.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Throttle {
    /// Stay at the configured policy.
    Normal,
    /// Drop to gentle rates and pause best-effort sampling.
    Gentle,
    /// Pause new outbound work until the window clears.
    Pause,
}

/// Observed traffic over `window_secs`, fed to the watchdog policy.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct TrafficWindow {
    pub attempts: u64,
    pub failures: u64,
    pub bytes_received: u64,
    pub window_secs: f64,
}

/// Watchdog thresholds. Small pure policy so the daemon can enforce it every
/// few seconds; the Phase 0 workspace has no long-running crawl loop yet, so
/// wiring it into the daemon is tracked in `docs/GAPS.md`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct WatchdogPolicy {
    pub min_attempts: u64,
    pub max_error_rate: f32,
    pub pause_error_rate: f32,
    pub max_bytes_per_sec: f64,
}

impl Default for WatchdogPolicy {
    fn default() -> Self {
        Self {
            min_attempts: 100,
            max_error_rate: 0.30,
            pause_error_rate: 0.50,
            // ~1 Mbit/s of metadata traffic; well below the published ~84 kbit/s gentle budget.
            max_bytes_per_sec: 128.0 * 1024.0,
        }
    }
}

impl WatchdogPolicy {
    /// Decide whether the crawler may continue, must drop to gentle rates, or
    /// must pause new outbound queries.
    pub fn assess(&self, window: &TrafficWindow) -> Throttle {
        if window.attempts < self.min_attempts {
            return Throttle::Normal;
        }
        let error_rate = window.failures as f32 / window.attempts.max(1) as f32;
        let bytes_per_sec =
            if window.window_secs > 0.0 { window.bytes_received as f64 / window.window_secs } else { f64::INFINITY };
        if error_rate >= self.pause_error_rate || bytes_per_sec > self.max_bytes_per_sec {
            Throttle::Pause
        } else if error_rate >= self.max_error_rate || bytes_per_sec > self.max_bytes_per_sec * 0.75 {
            Throttle::Gentle
        } else {
            Throttle::Normal
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum PolitenessError {
    #[error("DHT packet rate {value}/s is outside 1..={max}")]
    PacketsPerSec { value: u32, max: u32 },
    #[error("concurrent metadata fetches {value} is outside 1..={max}")]
    ConcurrentMetadata { value: usize, max: usize },
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn presets_match_the_adr_table() {
        assert_eq!(
            (PolitenessBudget::gentle().max_packets_per_sec, PolitenessBudget::gentle().max_concurrent_metadata),
            (20, 8)
        );
        assert_eq!(
            (PolitenessBudget::normal().max_packets_per_sec, PolitenessBudget::normal().max_concurrent_metadata),
            (75, 24)
        );
        assert_eq!(
            (
                PolitenessBudget::aggressive().max_packets_per_sec,
                PolitenessBudget::aggressive().max_concurrent_metadata
            ),
            (200, 64)
        );
        assert_eq!(PolitenessBudget::default(), PolitenessBudget::gentle());
    }

    #[test]
    fn watchdog_drops_rates_when_error_or_bandwidth_ceilings_are_exceeded() {
        let policy = WatchdogPolicy::default();
        let calm = TrafficWindow { attempts: 120, failures: 2, bytes_received: 100_000, window_secs: 10.0 };
        assert_eq!(policy.assess(&calm), Throttle::Normal);
        let errors = TrafficWindow { attempts: 120, failures: 42, bytes_received: 100_000, window_secs: 10.0 };
        assert_eq!(policy.assess(&errors), Throttle::Gentle);
        let failing = TrafficWindow { attempts: 120, failures: 80, bytes_received: 100_000, window_secs: 10.0 };
        assert_eq!(policy.assess(&failing), Throttle::Pause);
        let bandwidth = TrafficWindow { attempts: 120, failures: 0, bytes_received: 5_000_000, window_secs: 10.0 };
        assert_eq!(policy.assess(&bandwidth), Throttle::Pause);
        let small_sample = TrafficWindow { attempts: 10, failures: 10, bytes_received: 0, window_secs: 1.0 };
        assert_eq!(policy.assess(&small_sample), Throttle::Normal);
    }

    #[test]
    fn ceilings_reject_zero_and_above_aggressive() {
        assert!(PolitenessBudget::gentle().validate().is_ok());
        assert!(PolitenessBudget::aggressive().validate().is_ok());
        let too_fast = PolitenessBudget { max_packets_per_sec: 201, ..PolitenessBudget::gentle() };
        assert!(matches!(too_fast.validate(), Err(PolitenessError::PacketsPerSec { .. })));
        let zero_fast = PolitenessBudget { max_packets_per_sec: 0, ..PolitenessBudget::gentle() };
        assert!(matches!(zero_fast.validate(), Err(PolitenessError::PacketsPerSec { .. })));
        let too_many = PolitenessBudget { max_concurrent_metadata: 65, ..PolitenessBudget::gentle() };
        assert!(matches!(too_many.validate(), Err(PolitenessError::ConcurrentMetadata { .. })));
        let zero_many = PolitenessBudget { max_concurrent_metadata: 0, ..PolitenessBudget::gentle() };
        assert!(matches!(zero_many.validate(), Err(PolitenessError::ConcurrentMetadata { .. })));
    }
}
