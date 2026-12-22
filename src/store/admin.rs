use super::{Action, Backend, Error};
use crate::{
    model::Model,
    retention::{Plan, Policy},
};
use chrono::Utc;
use serde_json::{Value, json};
use std::collections::BTreeMap;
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
    fn render(mut self, model: &Model, policy: &Policy, now: i64) -> Value {
        let tables: Vec<_> = model
                .datasets
                .iter()
                .map(|(name, d)| {
                    let consumers: std::collections::BTreeMap<_, _> = d
                        .refs
                        .values()
                        .flat_map(|b| b.readers.keys())
                        .map(|(c, _)| (c, policy.days_for(name, c)))
                        .collect();
                    let TableUsage{reports,raw,first,last}=self.tables.remove(name).unwrap_or_default();
                    json!({
                        "name":name,"last_viewed_ms":d.last_viewed_ms,"days":policy.days_for(name,""),"consumers":consumers,
                        "oldest_ms":first,"newest_ms":last,"revisions":d.timeline.len(),"reports":reports,"report_bytes":raw
                    })
                })
                .collect();

        json!({
            "engine":self.engine,"allocated_bytes":self.allocated,"cap_bytes":policy.limit(),
            "last_roll_ms":model.last_roll_ms,"last_roll_count":model.last_roll_count,
            "rolled_reports":model.rolled_reports,"as_of_ms":now,"newest_ms":self.last,"reports":self.count,
            "report_bytes":self.raw,"body_bytes":self.body,"stored_body_bytes":self.stored,
            "archived_reports":self.archived,"batches":self.batches,"arrow_batches":self.arrow_batches,
            "oldest_ms":self.first,"state_bytes":self.saved,"protected_state_bytes":self.protected_state_bytes,"tables":tables,"policy":policy
        })
    }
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
        Action::Usage => {
            let usage = backend.usage().await?;
            Ok(Ok(usage.render(&*view.read().await, policy, now)))
        }
        Action::Viewed(name) => {
            if !policy.ui_behavior() {
                return Ok(Err(Error::Invalid("UI behavior is disabled")));
            }
            if !view.read().await.datasets.contains_key(&name) {
                return Ok(Err(Error::Invalid("unknown dataset")));
            }
            backend.viewed(view, policy, &name, now, pending).await?;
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
