//! Readiness: is the projection caught up with the topic?
//!
//! On startup the service replays `payment.events` from offset 0, and until
//! that replay finishes it serves an incomplete read model. `GET /ready`
//! compares the consumer's position on each assigned partition with the
//! partition's high watermark and answers `503` until every partition has
//! been read to the end.
//!
//! Readiness latches: once the replay has caught up, the service stays ready
//! and reports its current lag. Lag after that is normal live traffic, and a
//! probe that flapped to `503` under load would pull a healthy replica out of
//! rotation exactly when it is needed.
//!
//! The decision logic is plain functions over offsets ([`partition_lag`],
//! [`Gate`]) so it can be tested without a broker.

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use anyhow::{Context, Result};
use rdkafka::{
    Offset,
    consumer::{Consumer, StreamConsumer},
};
use serde::Serialize;

const WATERMARK_TIMEOUT: Duration = Duration::from_secs(2);

/// How far behind the end of one partition the consumer is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct PartitionLag {
    pub partition: i32,
    /// Next offset the consumer will read, or `None` before its first message.
    pub position: Option<i64>,
    pub high_watermark: i64,
    pub lag: i64,
}

/// Lag for one partition, given the consumer's position and the partition's
/// low and high watermarks.
///
/// With no position yet the consumer starts at the low watermark (it reads
/// from the earliest offset), so an empty partition has no lag and a
/// non-empty one is behind by everything it holds.
pub fn partition_lag(partition: i32, position: Option<i64>, low: i64, high: i64) -> PartitionLag {
    let next = position.unwrap_or(low).max(low);
    PartitionLag {
        partition,
        position,
        high_watermark: high,
        lag: (high - next).max(0),
    }
}

/// True once every assigned partition has been read to its high watermark.
/// No assignment means the consumer hasn't joined its group yet: not caught up.
pub fn caught_up(lags: &[PartitionLag]) -> bool {
    !lags.is_empty() && lags.iter().all(|p| p.lag == 0)
}

/// Latches readiness the first time the replay catches up.
#[derive(Debug, Default)]
pub struct Gate {
    ready: AtomicBool,
}

impl Gate {
    pub fn is_ready(&self) -> bool {
        self.ready.load(Ordering::Acquire)
    }

    /// Record a fresh lag measurement and return whether the service is ready.
    pub fn observe(&self, lags: &[PartitionLag]) -> bool {
        if caught_up(lags) {
            self.ready.store(true, Ordering::Release);
        }
        self.is_ready()
    }
}

/// Measure lag on every partition currently assigned to `consumer`.
///
/// `position` counts a message as read once it has been handed to the
/// application, which in this service happens just before it is applied to
/// the projection, so readiness can lead the projection by one event.
///
/// `fetch_watermarks` is a blocking broker round trip per partition, so call
/// this from a blocking thread. The round trips run concurrently: on the
/// consumer's connection each one queues behind the in-flight Fetch long-poll
/// (`fetch.wait.max.ms`, 500 ms by default), so one after another they would
/// add up to about half a second per partition.
pub fn measure(consumer: &StreamConsumer, topic: &str) -> Result<Vec<PartitionLag>> {
    let positions = consumer.position().context("reading consumer position")?;
    let elems = positions.elements_for_topic(topic);
    let mut lags = std::thread::scope(|s| {
        let probes: Vec<_> = elems
            .iter()
            .map(|elem| {
                let (partition, offset) = (elem.partition(), elem.offset());
                s.spawn(move || -> Result<PartitionLag> {
                    let (low, high) = consumer
                        .fetch_watermarks(topic, partition, WATERMARK_TIMEOUT)
                        .with_context(|| {
                            format!("fetching watermarks for partition {partition}")
                        })?;
                    let position = match offset {
                        Offset::Offset(n) => Some(n),
                        _ => None,
                    };
                    Ok(partition_lag(partition, position, low, high))
                })
            })
            .collect();
        probes
            .into_iter()
            .map(|p| p.join().expect("watermark probe panicked"))
            .collect::<Result<Vec<_>>>()
    })?;
    lags.sort_by_key(|p| p.partition);
    Ok(lags)
}

/// Everything the `/ready` handler needs.
pub struct Readiness {
    pub consumer: Arc<StreamConsumer>,
    pub topic: &'static str,
    pub gate: Gate,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lag_is_distance_from_position_to_high_watermark() {
        let p = partition_lag(3, Some(40), 0, 100);
        assert_eq!(p.lag, 60);
        assert_eq!(p.partition, 3);
        assert_eq!(partition_lag(0, Some(100), 0, 100).lag, 0);
    }

    #[test]
    fn no_position_yet_means_behind_by_whole_partition() {
        assert_eq!(partition_lag(0, None, 0, 25).lag, 25);
        // Retention has deleted the first 10 messages: only 15 remain to read.
        assert_eq!(partition_lag(0, None, 10, 25).lag, 15);
    }

    #[test]
    fn empty_partition_has_no_lag() {
        assert_eq!(partition_lag(0, None, 0, 0).lag, 0);
        assert_eq!(partition_lag(0, None, 7, 7).lag, 0);
    }

    #[test]
    fn position_below_low_watermark_counts_from_low() {
        assert_eq!(partition_lag(0, Some(2), 10, 25).lag, 15);
    }

    #[test]
    fn lag_never_negative() {
        // Watermarks are fetched after the position, but be safe anyway.
        assert_eq!(partition_lag(0, Some(30), 0, 25).lag, 0);
    }

    #[test]
    fn caught_up_needs_an_assignment_and_zero_lag_everywhere() {
        assert!(!caught_up(&[]));
        let done = [
            partition_lag(0, Some(5), 0, 5),
            partition_lag(1, None, 0, 0),
        ];
        assert!(caught_up(&done));
        let behind = [
            partition_lag(0, Some(5), 0, 5),
            partition_lag(1, Some(1), 0, 2),
        ];
        assert!(!caught_up(&behind));
    }

    #[test]
    fn gate_latches_once_caught_up() {
        let gate = Gate::default();
        assert!(!gate.observe(&[]));
        assert!(!gate.observe(&[partition_lag(0, Some(1), 0, 9)]));
        assert!(gate.observe(&[partition_lag(0, Some(9), 0, 9)]));
        // New traffic arrives: lag is reported but the service stays ready.
        assert!(gate.observe(&[partition_lag(0, Some(9), 0, 12)]));
        assert!(gate.is_ready());
    }
}
