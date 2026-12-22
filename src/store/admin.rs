use super::{Action, Backend, Error};
use crate::{
    model::Model,
    retention::{Plan, Policy},
};
use chrono::Utc;
use serde::Serialize;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::{future::Future, pin::Pin};
use tokio::sync::RwLock;

pub(super) struct CleanupPreview {
    token: String,
    created_at: i64,
    plan: Plan,
}
pub(super) type Pending = Option<CleanupPreview>;

#[derive(Default)]
pub(super) struct TableUsage {
    reports: i64,
    raw: i64,
    first: Option<i64>,
    last: Option<i64>,
}
#[derive(Default)]
pub(super) struct Usage {
    pub(super) engine: &'static str,
    pub(super) allocated: i64,
    pub(super) stored: i64,
    pub(super) saved: i64,
    pub(super) protected_state_bytes: Option<usize>,
    pub(super) archived: i64,
    pub(super) batches: i64,
    pub(super) arrow_batches: usize,
    pub(super) body: i64,
    pub(super) raw: i64,
    pub(super) count: i64,
    pub(super) first: Option<i64>,
    pub(super) last: Option<i64>,
    pub(super) tables: BTreeMap<String, TableUsage>,
}
impl Usage {
    pub(super) fn add(
        &mut self,
        name: String,
        reports: i64,
        raw: i64,
        body: i64,
        first: i64,
        last: i64,
    ) {
        self.count += reports;
        self.raw += raw;
        self.body += body;
        self.first = Some(self.first.map_or(first, |t| t.min(first)));
        self.last = Some(self.last.map_or(last, |t| t.max(last)));
        self.tables.insert(
            name,
            TableUsage {
                reports,
                raw,
                first: Some(first),
                last: Some(last),
            },
        );
    }
    pub(super) fn render(
        mut self,
        context: UsageContext,
        policy: &Policy,
    ) -> anyhow::Result<Value> {
        let tables = context
            .tables
            .into_iter()
            .map(|table| {
                let usage = self.tables.remove(&table.name).unwrap_or_default();
                TableStatus {
                    name: table.name,
                    last_viewed_ms: table.last_viewed_ms,
                    days: table.days,
                    consumers: table.consumers,
                    revisions: table.revisions,
                    oldest_ms: usage.first,
                    newest_ms: usage.last,
                    reports: usage.reports,
                    report_bytes: usage.raw,
                }
            })
            .collect();
        Ok(serde_json::to_value(StorageStatus {
            engine: self.engine,
            allocated_bytes: self.allocated,
            cap_bytes: policy.limit(),
            last_roll_ms: context.last_roll_ms,
            last_roll_count: context.last_roll_count,
            rolled_reports: context.rolled_reports,
            as_of_ms: context.now,
            newest_ms: self.last,
            reports: self.count,
            report_bytes: self.raw,
            body_bytes: self.body,
            stored_body_bytes: self.stored,
            archived_reports: self.archived,
            batches: self.batches,
            arrow_batches: self.arrow_batches,
            oldest_ms: self.first,
            state_bytes: self.saved,
            protected_state_bytes: self.protected_state_bytes,
            tables,
            policy,
        })?)
    }
}

pub(super) enum UsageQuery {
    Ready(Usage),
    Snapshot(Pin<Box<dyn Future<Output = anyhow::Result<Usage>> + Send>>),
}

impl UsageQuery {
    pub(super) async fn collect(self) -> anyhow::Result<Usage> {
        match self {
            Self::Ready(usage) => Ok(usage),
            Self::Snapshot(query) => query.await,
        }
    }
}

struct TableContext {
    name: String,
    last_viewed_ms: Option<i64>,
    days: u32,
    consumers: BTreeMap<String, u32>,
    revisions: usize,
}

/// Copy only the counters and reader identifiers needed to render a storage
/// query; the Arrow scan can run without pinning the live projection lock.
pub(super) struct UsageContext {
    now: i64,
    last_roll_ms: Option<i64>,
    last_roll_count: u64,
    rolled_reports: u64,
    tables: Vec<TableContext>,
}

impl UsageContext {
    pub(super) fn capture(model: &Model, policy: &Policy, now: i64) -> Self {
        Self {
            now,
            last_roll_ms: model.last_roll_ms,
            last_roll_count: model.last_roll_count,
            rolled_reports: model.rolled_reports,
            tables: model
                .datasets
                .iter()
                .map(|(name, dataset)| TableContext {
                    name: name.clone(),
                    last_viewed_ms: dataset.last_viewed_ms,
                    days: policy.days_for(name, ""),
                    consumers: dataset
                        .refs
                        .values()
                        .flat_map(|reference| reference.readers.keys())
                        .map(|(consumer, _)| (consumer.clone(), policy.days_for(name, consumer)))
                        .collect(),
                    revisions: dataset.timeline.len(),
                })
                .collect(),
        }
    }
}

#[derive(Serialize)]
struct TableStatus {
    name: String,
    last_viewed_ms: Option<i64>,
    days: u32,
    consumers: BTreeMap<String, u32>,
    oldest_ms: Option<i64>,
    newest_ms: Option<i64>,
    revisions: usize,
    reports: i64,
    report_bytes: i64,
}

#[derive(Serialize)]
struct StorageStatus<'a> {
    engine: &'static str,
    allocated_bytes: i64,
    cap_bytes: i64,
    last_roll_ms: Option<i64>,
    last_roll_count: u64,
    rolled_reports: u64,
    as_of_ms: i64,
    newest_ms: Option<i64>,
    reports: i64,
    report_bytes: i64,
    body_bytes: i64,
    stored_body_bytes: i64,
    archived_reports: i64,
    batches: i64,
    arrow_batches: usize,
    oldest_ms: Option<i64>,
    state_bytes: i64,
    protected_state_bytes: Option<usize>,
    tables: Vec<TableStatus>,
    policy: &'a Policy,
}

pub(super) async fn execute(
    backend: &mut dyn Backend,
    view: &RwLock<Model>,
    policy: &Policy,
    pending: &mut Pending,
    action: Action,
) -> anyhow::Result<Result<Value, Error>> {
    let now = Utc::now().timestamp_millis();
    match action {
        Action::Usage => unreachable!("usage is handled by the query worker"),
        Action::Viewed(name) => {
            if !policy.ui_behavior() {
                return Ok(Err(Error::Invalid("UI behavior is disabled")));
            }
            if !view.read().await.datasets.contains_key(&name) {
                return Ok(Err(Error::Invalid("unknown dataset")));
            }
            if backend.viewed(view, policy, &name, now).await? {
                *pending = None;
            }
            view.write()
                .await
                .datasets
                .get_mut(&name)
                .unwrap()
                .last_viewed_ms = Some(now);
            Ok(Ok(json!({"last_viewed_ms":now})))
        }
        Action::Preview(filter) => {
            let plan = backend.preview(policy, now, &filter).await?;
            let token = format!("{:032x}", rand::random::<u128>());
            let result = json!({"reports":plan.ids.len(),"bytes":plan.bytes,"token":token});
            *pending = Some(CleanupPreview {
                token,
                created_at: now,
                plan,
            });
            Ok(Ok(result))
        }
        Action::Confirm(token) => {
            if pending
                .as_ref()
                .is_none_or(|preview| token != preview.token || now - preview.created_at > 120000)
            {
                return Ok(Err(Error::Conflict(
                    "Preview expired. Review the selection again.",
                )));
            }
            let plan = pending.take().unwrap().plan;
            let count = plan.ids.len();
            if count > 0 {
                backend.clear(view, policy, plan).await?;
            }
            Ok(Ok(json!({"cleared":count})))
        }
    }
}
