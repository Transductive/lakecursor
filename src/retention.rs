use crate::{
    model::{CHECKPOINT, MINUTE, Model, PROCESSED, PROGRESS},
    protocol::Event,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet};

pub(crate) const DAY: i64 = 1440 * MINUTE;
#[derive(Clone, Copy, Debug, Serialize, PartialEq, Eq, clap::ValueEnum)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum EvictionPolicy {
    #[value(name = "OLDEST_FIRST")]
    OldestFirst,
    #[value(name = "UI_BEHAVIOR")]
    UiBehavior,
}
#[derive(Serialize)]
pub struct Policy {
    pub days: u32,
    pub tables: BTreeMap<String, Rule>,
    pub budget_mb: u32,
    pub eviction_policy: EvictionPolicy,
}
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Rule {
    days: Option<u32>,
    #[serde(default)]
    consumers: BTreeMap<String, u32>,
}
impl Policy {
    pub fn new(days: u32, rules: &str) -> anyhow::Result<Self> {
        let tables: BTreeMap<String, Rule> = serde_json::from_str(rules)?;
        anyhow::ensure!(
            days > 0
                && tables
                    .values()
                    .all(|r| r.days != Some(0) && r.consumers.values().all(|n| *n > 0)),
            "retention days must be positive"
        );
        Ok(Self {
            days,
            tables,
            budget_mb: 50,
            eviction_policy: EvictionPolicy::OldestFirst,
        })
    }
    pub(crate) fn ui_behavior(&self) -> bool {
        self.eviction_policy == EvictionPolicy::UiBehavior
    }
    pub(crate) fn limit(&self) -> i64 {
        i64::from(self.budget_mb) * 1_000_000
    }
    pub fn days_for(&self, dataset: &str, consumer: &str) -> u32 {
        self.tables
            .get(dataset)
            .and_then(|t| {
                t.consumers
                    .get(consumer)
                    .copied()
                    .filter(|_| !consumer.is_empty())
                    .or(t.days)
            })
            .unwrap_or(self.days)
    }
    pub(crate) fn cutoff(&self, now: i64, filter: Option<&Filter>) -> i64 {
        now - DAY * i64::from(filter.map_or_else(|| self.minimum_days(), |f| f.older_than_days))
    }
    pub(crate) fn eligible(
        &self,
        event: &Event,
        received: i64,
        now: i64,
        filter: Option<&Filter>,
    ) -> bool {
        match filter {
            Some(filter) => received < self.cutoff(now, Some(filter)) && filter.matches(event),
            None => {
                received < now - DAY * i64::from(self.days_for(&event.dataset, &event.consumer))
            }
        }
    }
    pub fn minimum_days(&self) -> u32 {
        self.tables
            .values()
            .flat_map(|r| r.days.into_iter().chain(r.consumers.values().copied()))
            .fold(self.days, u32::min)
    }
}

// A table can lose newer reports than its neighbours. Include sequence in
// the boundary so reports arriving in the same millisecond stay ordered.
#[derive(Default)]
pub(crate) struct Evicted {
    through: HashMap<String, (i64, i64)>,
    pub(crate) all: bool,
}
impl Evicted {
    pub(crate) fn record(&mut self, name: &str, received: i64, seq: i64) {
        let key = (received, seq);
        if let Some(last) = self.through.get_mut(name) {
            *last = (*last).max(key);
        } else {
            self.through.insert(name.to_string(), key);
        }
    }
}

impl Model {
    pub(crate) fn trim_history(&mut self, policy: &Policy, now: i64, evicted: &Evicted) {
        for (name, d) in &mut self.datasets {
            let cutoff = now - i64::from(policy.days_for(name, "")) * DAY;
            let boundary = evicted.through.get(name);
            let heads: HashSet<_> = d.refs.values().map(|b| b.head.as_str()).collect();
            let positions: HashSet<_> = d
                .refs
                .values()
                .flat_map(|b| {
                    b.readers
                        .values()
                        .flat_map(|r| [r.checkpoint.as_str(), r.processed.as_str()])
                })
                .collect();
            // The reader already owns its pointer. No reader or pace sample
            // retains a chain of revisions. Preserve source-confirmed expiry
            // on a position even if its other metadata ages out.
            let mut removed = HashSet::new();
            d.revisions.retain(|id, r| {
                let retain = heads.contains(id.as_str())
                    || (!evicted.all
                        && r.last_received >= cutoff
                        && !boundary.is_some_and(|&end| (r.last_received, r.last_seq) <= end));
                if retain {
                    return true;
                }
                if r.evicted || r.observed.is_some() {
                    removed.insert(id.clone());
                }
                if r.expired && positions.contains(id.as_str()) {
                    *r = crate::model::Revision {
                        expired: true,
                        evicted: removed.contains(id),
                        ..Default::default()
                    };
                    return true;
                }
                false
            });
            d.timeline
                .retain(|(_, _, id)| d.revisions.get(id).is_some_and(|r| r.observed.is_some()));
            // Keep one marker at each retained edge, never a list of old IDs.
            let mut edges = BTreeMap::new();
            for r in d.revisions.values_mut() {
                r.children = 0;
                if !r.parent.is_empty() {
                    *edges.entry(r.parent.clone()).or_default() += 1usize;
                }
            }
            for (id, children) in edges {
                let was_removed = removed.contains(&id);
                let node = d.revisions.entry(id).or_default();
                node.children = children;
                node.evicted |= was_removed;
            }
        }
        self.processed_minutes
            .retain(|minute, _| *minute >= now / MINUTE - 1440);
        self.minutes
            .retain(|minute, _| *minute >= now / MINUTE - 1440);
    }
}

#[derive(Debug, Deserialize, Serialize, Clone, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum Category {
    All,
    Progress,
    Processed,
    Checkpoints,
    Metadata,
}
fn category(e: &Event) -> Category {
    match e.kind.as_str() {
        PROGRESS | crate::model::KAFKA_GROUP => Category::Progress,
        PROCESSED => Category::Processed,
        CHECKPOINT => Category::Checkpoints,
        _ => Category::Metadata,
    }
}
#[derive(Deserialize, Serialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct Filter {
    pub dataset: String,
    pub consumer: String,
    pub category: Category,
    pub older_than_days: u32,
}
impl Filter {
    pub(crate) fn matches(&self, e: &Event) -> bool {
        (self.dataset.is_empty() || self.dataset == e.dataset)
            && (self.consumer.is_empty() || self.consumer == e.consumer)
            && (self.category == Category::All || self.category == category(e))
    }
}
#[derive(Default)]
pub struct Plan {
    pub ids: Vec<i64>,
    pub bytes: usize,
}

#[derive(Debug)]
pub struct CapacityExceeded;
impl std::fmt::Display for CapacityExceeded {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("The storage cap cannot fit the protected reader state. Increase LAKECURSOR_STORAGE_BUDGET_MB.")
    }
}
impl std::error::Error for CapacityExceeded {}
