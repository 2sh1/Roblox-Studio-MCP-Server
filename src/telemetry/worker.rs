use std::{
    sync::atomic::{AtomicU64, Ordering::Relaxed},
    time::Duration,
};

#[derive(Default)]
pub struct Stats {
    calls: AtomicU64,
    errors: AtomicU64,
    time: AtomicU64,
}

impl Stats {
    pub fn add(&self, latency: Duration, failed: bool) {
        self.calls.fetch_add(1, Relaxed);
        self.errors.fetch_add(u64::from(failed), Relaxed);
        self.time.fetch_add(latency.as_millis() as u64, Relaxed);
    }

    pub fn log(&self) {
        eprintln!(
            "Studio tool calls: {}, errors: {}, total latency: {} ms",
            self.calls.load(Relaxed),
            self.errors.load(Relaxed),
            self.time.load(Relaxed)
        );
    }
}
