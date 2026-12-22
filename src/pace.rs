use crate::{
    model::{Branch, Dataset, Lag, MINUTE, Reader, STALE_MS},
    protocol::Event,
};
use serde::{Deserialize, Serialize};
use std::collections::VecDeque;

#[derive(Clone, Default, Serialize, Deserialize)]
pub struct Work {
    pub bytes: Option<i64>,
    pub records: Option<i64>,
    pub since: Option<i64>,
    pub duration_ms: Option<i64>,
    #[serde(default)]
    pub last_throughput_bps: Option<i64>,
    samples: VecDeque<Sample>,
}
#[derive(Clone, Serialize, Deserialize)]
struct Sample {
    time: i64,
    position: String,
    head: String,
}

#[derive(Default, Serialize)]
pub struct Pace {
    pub window_ms: Option<i64>,
    pub advanced_bps: Option<i64>,
    pub incoming_bps: Option<i64>,
    pub catch_up_ms: Option<i64>,
}

impl Work {
    pub(crate) fn retained_bytes(&self) -> usize {
        self.samples.capacity() * std::mem::size_of::<Sample>()
            + self
                .samples
                .iter()
                .map(|sample| sample.position.capacity() + sample.head.capacity())
                .sum::<usize>()
    }
    // Count measured work exactly once per accepted event, even on replay or late arrival.
    pub fn record(&mut self, e: &Event, received: i64) {
        if e.processed_bytes.is_some() || e.processed_records.is_some() {
            self.since.get_or_insert(received);
        }
        for (total, delta) in [
            (&mut self.bytes, e.processed_bytes),
            (&mut self.records, e.processed_records),
        ] {
            if let Some(n) = delta {
                *total = Some(total.unwrap_or_default().saturating_add(n));
            }
        }
    }
    pub fn reset_window(&mut self) {
        self.samples.clear();
    }
    pub fn sample(&mut self, time: i64, e: &Event, head: &str) {
        self.duration_ms = e.duration_ms;
        self.last_throughput_bps = e
            .processed_bytes
            .zip(e.duration_ms)
            .filter(|(_, ms)| *ms > 0)
            .and_then(|(bytes, ms)| i64::try_from(i128::from(bytes) * 1000 / i128::from(ms)).ok());
        while self
            .samples
            .front()
            .is_some_and(|s| time - s.time > 5 * MINUTE)
        {
            self.samples.pop_front();
        }
        // Only the oldest sample is needed. Bound memory for frequent completions.
        if head.is_empty() || self.samples.back().is_some_and(|s| time - s.time < 5000) {
            return;
        }
        self.samples.push_back(Sample {
            time,
            position: e.revision.clone(),
            head: head.into(),
        });
    }
}

impl Dataset {
    pub fn expired(&self, id: &str) -> bool {
        self.revisions.get(id).is_some_and(|r| r.expired)
    }
    pub fn pace(&self, b: &Branch, r: &Reader, lag: &Lag, now: i64) -> Pace {
        let mut result = Pace::default();
        if now - r.position_ms() > STALE_MS
            || now - b.updated > STALE_MS
            || self.expired(r.position())
            || self.expired(&b.head)
            || !r.replay_until.is_empty()
        {
            return result;
        }
        let Some(start) = r.work.samples.iter().find(|s| now - s.time <= 5 * MINUTE) else {
            return result;
        };
        let span = now - start.time;
        if span < 30_000 || start.time >= r.position_ms() {
            return result;
        }
        // Snapshot deltas measure logical progress. I/O counters can include retries
        // and filtered scans and therefore cannot determine time to head.
        let advanced = self.lag(r.position(), &start.position).bytes;
        let incoming = self.lag(&b.head, &start.head).bytes;
        let rate = |n: i64| (n as f64 * 1000.0 / span as f64).round() as i64;
        result.window_ms = Some(span);
        result.advanced_bps = advanced.map(rate);
        result.incoming_bps = incoming.map(rate);
        if let (Some(done), Some(added), Some(remaining)) = (advanced, incoming, lag.bytes)
            && done > added
            && remaining > 0
        {
            result.catch_up_ms =
                i64::try_from((remaining as i128 * span as i128) / (done - added) as i128).ok();
        }
        result
    }
}
