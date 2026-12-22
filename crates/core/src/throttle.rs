use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::Mutex;

struct BucketState {
    tokens: f64,
    last_refill: Instant,
}

/// Shared async token-bucket bandwidth limiter across all download workers.
/// A limit of 0 means unlimited.
pub struct BandwidthLimiter {
    limit_bps: AtomicU64,
    state: Mutex<BucketState>,
}

impl BandwidthLimiter {
    pub fn new(limit_bps: Option<u64>) -> Self {
        Self {
            limit_bps: AtomicU64::new(limit_bps.unwrap_or(0)),
            state: Mutex::new(BucketState {
                tokens: 0.0,
                last_refill: Instant::now(),
            }),
        }
    }

    pub fn set_limit(&self, limit_bps: Option<u64>) {
        self.limit_bps
            .store(limit_bps.unwrap_or(0), Ordering::Relaxed);
    }

    pub fn get_limit(&self) -> Option<u64> {
        let v = self.limit_bps.load(Ordering::Relaxed);
        if v == 0 { None } else { Some(v) }
    }

    /// Acquire permission to consume `bytes` bytes, sleeping if over the configured rate.
    pub async fn acquire(&self, bytes: usize) {
        let rate = self.limit_bps.load(Ordering::Relaxed);
        if rate == 0 || bytes == 0 {
            return;
        }

        let needed = bytes as f64;
        let rate_f = rate as f64;
        // Allow small burst (0.25s worth of tokens, min 64 KiB) for smooth TCP flow
        let max_burst = (rate_f * 0.25).max(65_536.0);

        loop {
            let sleep_dur = {
                let mut st = self.state.lock().await;
                let now = Instant::now();
                let elapsed = now.duration_since(st.last_refill).as_secs_f64();
                st.last_refill = now;
                st.tokens = (st.tokens + elapsed * rate_f).min(max_burst);

                if st.tokens >= needed {
                    st.tokens -= needed;
                    return;
                } else {
                    let deficit = needed - st.tokens;
                    st.tokens = 0.0;
                    Duration::from_secs_f64((deficit / rate_f).min(0.5))
                }
            };

            // Re-check if user removed the limit while waiting
            if self.limit_bps.load(Ordering::Relaxed) == 0 {
                return;
            }
            tokio::time::sleep(sleep_dur).await;
        }
    }
}
