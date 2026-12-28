mod actor;
mod admin;
mod memory;
mod sql;
mod sql_retention;
use crate::{
    model::Model,
    protocol::{Event, Receipt},
    retention::{CapacityExceeded, Filter, Plan, Policy},
};
use admin::{Usage, UsageQuery};
use chrono::Utc;
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::Arc;
use tokio::sync::{OwnedSemaphorePermit, RwLock, Semaphore, mpsc, oneshot};

#[derive(Debug)]
pub enum Error {
    Invalid(&'static str),
    Conflict(&'static str),
    Unavailable,
    Busy,
    Full,
}

type Reply = oneshot::Sender<Result<Receipt, Error>>;

#[derive(Default)]
pub(crate) struct History {
    pub reports: Vec<(i64, Event)>,
    pub cursor: Option<i64>,
    pub oldest: bool,
}

// Storage reports the effects of a committed write. The actor owns the
// lifetime of administrative cleanup previews.
struct AppendOutcome {
    receipt: Receipt,
    history_reconciled: bool,
}

impl AppendOutcome {
    fn written(event_id: String, history_reconciled: bool) -> Self {
        Self {
            receipt: Receipt {
                event_id,
                duplicate: false,
            },
            history_reconciled,
        }
    }

    fn duplicate(event_id: String) -> Self {
        Self {
            receipt: Receipt {
                event_id,
                duplicate: true,
            },
            history_reconciled: false,
        }
    }
}

// A single writer owns the selected backend, including during cleanup.
#[tonic::async_trait]
trait Backend: Send {
    // Memory stores this directly on the dataset. Persistent backends
    // commit it before the shared projection publishes the new timestamp.
    // Returns whether capacity reconciliation was committed.
    async fn viewed(
        &mut self,
        _view: &RwLock<Model>,
        _policy: &Policy,
        _name: &str,
        _now: i64,
    ) -> anyhow::Result<bool> {
        Ok(false)
    }
    async fn append(
        &mut self,
        view: &RwLock<Model>,
        event: Event,
        policy: &Policy,
    ) -> anyhow::Result<Result<AppendOutcome, Error>>;
    async fn history_page(&mut self, oldest: bool, start: Option<i64>) -> anyhow::Result<History>;
    async fn prepare_usage(&mut self) -> anyhow::Result<UsageQuery>;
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

enum Command {
    History(bool, Option<i64>, oneshot::Sender<Result<History, Error>>),
    Report(Box<Event>, Reply),
    Admin(Action, oneshot::Sender<Result<Value, Error>>),
    Shutdown(oneshot::Sender<()>),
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
    pub(crate) broker_cache: Arc<RwLock<BTreeMap<String, Vec<BrokerCacheSample>>>>,
    tx: mpsc::Sender<Command>,
    admission: Arc<Semaphore>,
    pub policy: Arc<Policy>,
}

/// Latest broker-wide measurements only; outside the retained report history.
#[derive(Clone, Default, serde::Serialize)]
pub(crate) struct BrokerCacheSample {
    pub broker: String,
    pub observed_ms: i64,
    pub wal_cache_bytes: Option<u64>,
    pub block_cache_bytes: Option<u64>,
    pub log_hits: Option<u64>,
    pub log_misses: Option<u64>,
    pub block_hits: Option<u64>,
    pub block_misses: Option<u64>,
    pub stale_after_ms: i64,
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
        let (tx, rx) = mpsc::channel::<Command>(256);
        let policy = Arc::new(policy);
        let rules = policy.clone();
        backend
            .sweep(&view, &policy, Utc::now().timestamp_millis())
            .await?;
        let projection = view.clone();
        tokio::spawn(actor::run(backend, projection, rules, rx));
        Ok(Self {
            view,
            broker_cache: Default::default(),
            tx,
            policy,
            admission: Arc::new(Semaphore::new(64)),
        })
    }

    pub async fn report(&self, mut e: Event) -> Result<Receipt, Error> {
        e.normalize(Utc::now().timestamp_millis())
            .map_err(Error::Invalid)?;
        let (tx, rx) = oneshot::channel();
        self.tx
            .try_send(Command::Report(Box::new(e), tx))
            .map_err(|e| match e {
                mpsc::error::TrySendError::Full(_) => Error::Busy,
                mpsc::error::TrySendError::Closed(_) => Error::Unavailable,
            })?;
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
    // Reserve before HTTP body decoding, and hold until the report completes.
    pub(crate) fn admit(&self) -> Result<OwnedSemaphorePermit, Error> {
        self.admission
            .clone()
            .try_acquire_owned()
            .map_err(|_| Error::Busy)
    }

    /// Stop accepting commands and drain everything already accepted by the writer.
    pub async fn shutdown(&self) -> Result<(), Error> {
        self.admission.close();
        let (tx, rx) = oneshot::channel();
        self.tx
            .send(Command::Shutdown(tx))
            .await
            .map_err(|_| Error::Unavailable)?;
        rx.await.map_err(|_| Error::Unavailable)
    }

    pub(crate) async fn closed(&self) {
        self.tx.closed().await;
    }

    pub fn available(&self) -> bool {
        !self.tx.is_closed()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn admission_is_bounded_and_releases_slots() {
        let store = Store::open("memory").await.unwrap();
        let permits: Vec<_> = (0..64).map(|_| store.admit().unwrap()).collect();
        assert!(matches!(store.admit(), Err(Error::Busy)));
        drop(permits);
        assert!(store.admit().is_ok());
        store.shutdown().await.unwrap();
        assert!(!store.available());
    }
}
