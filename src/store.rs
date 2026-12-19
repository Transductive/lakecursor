mod memory;
mod sql;
use crate::{
    model::Model,
    protocol::{Event, Receipt},
    retention::{CapacityExceeded, Filter, Plan, Policy},
};
use chrono::Utc;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::Arc;
use tokio::sync::{RwLock, mpsc, oneshot};

#[derive(Debug)]
pub enum Error {
    Invalid(&'static str),
    Conflict(&'static str),
    Unavailable,
    Full,
}

type Reply = oneshot::Sender<Result<Receipt, Error>>;

#[derive(Default)]
pub(crate) struct History {
    pub reports: Vec<(i64, Event)>,
    pub cursor: Option<i64>,
    pub oldest: bool,
}

type Pending = Option<(String, i64, Plan)>;

// A single writer owns the selected backend, including during cleanup.
// Keep API behavior and preview invalidation identical across storage engines.
#[tonic::async_trait]
trait Backend: Send {
    // Memory stores this directly on the dataset. Persistent backends
    // commit it before the shared projection publishes the new timestamp.
    async fn viewed(
        &mut self,
        _view: &RwLock<Model>,
        _policy: &Policy,
        _name: &str,
        _now: i64,
        _pending: &mut Pending,
    ) -> anyhow::Result<()> {
        Ok(())
    }
    async fn append(
        &mut self,
        view: &RwLock<Model>,
        event: Event,
        policy: &Policy,
        pending: &mut Pending,
    ) -> anyhow::Result<Result<Receipt, Error>>;
    async fn history_page(&mut self, oldest: bool, start: Option<i64>) -> anyhow::Result<History>;
    async fn usage(&mut self) -> anyhow::Result<Usage>;
    async fn sweep(
        &mut self,
        view: &RwLock<Model>,
        policy: &Policy,
        now: i64,
    ) -> anyhow::Result<()>;
    async fn preview(&mut self, policy: &Policy, now: i64, filter: &Filter)
    -> anyhow::Result<Plan>;
    async fn clear(
        &mut self,
        view: &RwLock<Model>,
        policy: &Policy,
        plan: Plan,
    ) -> anyhow::Result<()>;
}

#[derive(Default)]
struct TableUsage {
    reports: i64,
    raw: i64,
    first: Option<i64>,
    last: Option<i64>,
}
#[derive(Default)]
struct Usage {
    engine: &'static str,
    allocated: i64,
    stored: i64,
    saved: i64,
    archived: i64,
    batches: i64,
    arrow_batches: usize,
    body: i64,
    raw: i64,
    count: i64,
    first: Option<i64>,
    last: Option<i64>,
    tables: BTreeMap<String, TableUsage>,
}
impl Usage {
    fn add(&mut self, name: String, reports: i64, raw: i64, body: i64, first: i64, last: i64) {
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
            "oldest_ms":self.first,"state_bytes":self.saved,"tables":tables,"policy":policy
        })
    }
}
enum Command {
    History(bool, Option<i64>, oneshot::Sender<Result<History, Error>>),
    Report(Box<Event>, Reply),
    Admin(Action, oneshot::Sender<Result<Value, Error>>),
}
pub enum Action {
    Usage,
    Viewed(String),
    Preview(Filter),
    Confirm(String),
}
#[derive(Clone)]
pub struct Store {
    pub(crate) view: Arc<RwLock<Model>>,
    tx: mpsc::Sender<Command>,
    pub policy: Arc<Policy>,
}

impl Store {
    pub async fn open(url: &str) -> anyhow::Result<Self> {
        Self::open_with_policy(url, Policy::new(7, "{}")?).await
    }
    pub async fn open_with_policy(url: &str, policy: Policy) -> anyhow::Result<Self> {
        anyhow::ensure!(policy.budget_mb > 0, "storage budget must be positive");
        let (mut backend, model): (Box<dyn Backend>, Model) = if url == "memory" {
            (Box::new(memory::Memory::default()), Model::default())
        } else {
            anyhow::ensure!(
                url.starts_with("postgres://")
                    || url.starts_with("postgresql://")
                    || url.starts_with("sqlite:"),
                "expected memory, a PostgreSQL URL or a SQLite URL"
            );
            let (sql, model) = sql::Sql::open(url, &policy).await?;
            (Box::new(sql), model)
        };
        let view = Arc::new(RwLock::new(model));
        let (tx, mut rx) = mpsc::channel::<Command>(256);
        let policy = Arc::new(policy);
        let rules = policy.clone();
        backend
            .sweep(&view, &policy, Utc::now().timestamp_millis())
            .await?;
        let projection = view.clone();
        // A disconnected caller must never cancel a write between commit and projection.
        tokio::spawn(async move {
            let mut pending: Pending = None;
            let period = std::time::Duration::from_secs(3600);
            let mut timer = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
            loop {
                let cmd = tokio::select! {
                    _=timer.tick()=>{
                        pending=None;
                        if let Err(err)=backend.sweep(&projection,&rules,Utc::now().timestamp_millis()).await {
                            if err.is::<CapacityExceeded>() {
                                eprintln!("cleanup rolled back: {err}");
                                continue;
                            }
                            eprintln!("retention failed, restart to recover: {err}");
                            break;
                        }
                        continue;
                    }
                    cmd=rx.recv()=>cmd,
                };
                let (event, reply) = match cmd {
                    None => break,
                    Some(Command::Report(event, reply)) => (*event, reply),
                    Some(Command::History(oldest, start, reply)) => {
                        let _ = reply.send(
                            backend
                                .history_page(oldest, start)
                                .await
                                .map_err(|_| Error::Unavailable),
                        );
                        continue;
                    }
                    Some(Command::Admin(action, reply)) => {
                        let modifying = matches!(action, Action::Confirm(_));
                        match admin(backend.as_mut(), &projection, &rules, &mut pending, action)
                            .await
                        {
                            Ok(result) => {
                                let _ = reply.send(result);
                            }
                            Err(err) if err.is::<CapacityExceeded>() => {
                                let _ = reply.send(Err(Error::Full));
                            }
                            Err(err) => {
                                eprintln!("storage operation failed: {err}");
                                let _ = reply.send(Err(Error::Unavailable));
                                if modifying {
                                    break;
                                }
                            }
                        }
                        continue;
                    }
                };
                match backend
                    .append(&projection, event, &rules, &mut pending)
                    .await
                {
                    Ok(result) => {
                        let _ = reply.send(result);
                    }
                    Err(err) if err.is::<CapacityExceeded>() => {
                        let _ = reply.send(Err(Error::Full));
                    }
                    Err(err) => {
                        eprintln!("event log unavailable, restart to recover: {err}");
                        let _ = reply.send(Err(Error::Unavailable));
                        break;
                    }
                }
            }
        });
        Ok(Self { view, tx, policy })
    }

    pub async fn report(&self, mut e: Event) -> Result<Receipt, Error> {
        e.normalize(Utc::now().timestamp_millis())
            .map_err(Error::Invalid)?;
        let (tx, rx) = oneshot::channel();
        self.tx
            .send(Command::Report(Box::new(e), tx))
            .await
            .map_err(|_| Error::Unavailable)?;
        rx.await.map_err(|_| Error::Unavailable)?
    }

    pub(crate) async fn history(&self, oldest: bool, start: Option<i64>) -> Result<History, Error> {
        let (tx, rx) = oneshot::channel();
        self.tx
            .send(Command::History(oldest, start, tx))
            .await
            .map_err(|_| Error::Unavailable)?;
        rx.await.map_err(|_| Error::Unavailable)?
    }
    pub async fn admin(&self, action: Action) -> Result<Value, Error> {
        let (tx, rx) = oneshot::channel();
        self.tx
            .send(Command::Admin(action, tx))
            .await
            .map_err(|_| Error::Unavailable)?;
        rx.await.map_err(|_| Error::Unavailable)?
    }
    pub fn available(&self) -> bool {
        !self.tx.is_closed()
    }
}

async fn admin(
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
            *pending = Some((token, now, plan));
            Ok(Ok(result))
        }
        Action::Confirm(token) => {
            if pending
                .as_ref()
                .is_none_or(|(key, ts, _)| token != *key || now - *ts > 120000)
            {
                return Ok(Err(Error::Conflict(
                    "Preview expired. Review the selection again.",
                )));
            }
            let (_, _, plan) = pending.take().unwrap();
            let count = plan.ids.len();
            if count > 0 {
                backend.clear(view, policy, plan).await?;
            }
            Ok(Ok(json!({"cleared":count})))
        }
    }
}
