use super::{Action, Backend, CapacityExceeded, Command, Error, Model, Policy, admin};
use admin::Pending;
use chrono::Utc;
use std::sync::Arc;
use tokio::sync::{RwLock, mpsc};

// A disconnected caller must never cancel a write between commit and projection.
pub(super) async fn run(
    mut backend: Box<dyn Backend>,
    projection: Arc<RwLock<Model>>,
    rules: Arc<Policy>,
    mut rx: mpsc::Receiver<Command>,
) {
    let mut pending: Pending = None;
    let mut usage_task: Option<tokio::task::JoinHandle<()>> = None;
    let mut shutdown: Option<tokio::sync::oneshot::Sender<()>> = None;
    let period = std::time::Duration::from_secs(3600);
    let mut timer = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
    loop {
        let cmd = tokio::select! {
            _=timer.tick(), if shutdown.is_none()=>{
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
            None => {
                drop(backend);
                if let Some(task) = usage_task {
                    let _ = task.await;
                }
                if let Some(reply) = shutdown {
                    let _ = reply.send(());
                }
                return;
            }
            Some(Command::Report(event, reply)) => (*event, reply),
            Some(Command::Shutdown(reply)) => {
                rx.close();
                shutdown = Some(reply);
                continue;
            }
            Some(Command::History(oldest, start, reply)) => {
                let _ = reply.send(
                    backend
                        .history_page(oldest, start)
                        .await
                        .map_err(|_| Error::Unavailable),
                );
                continue;
            }
            Some(Command::Admin(Action::Usage, reply)) => {
                if usage_task.as_ref().is_some_and(|task| !task.is_finished()) {
                    let _ = reply.send(Err(Error::Busy));
                    continue;
                }
                match backend.prepare_usage().await {
                    Ok(query) => {
                        let context = admin::UsageContext::capture(
                            &*projection.read().await,
                            &rules,
                            Utc::now().timestamp_millis(),
                        );
                        let policy = rules.clone();
                        // At most one outstanding usage snapshot per store. It
                        // releases all Arrow buffers when the query finishes.
                        usage_task = Some(tokio::spawn(async move {
                            let result = match query.collect().await {
                                Ok(usage) => usage.render(context, &policy),
                                Err(error) => Err(error),
                            };
                            let _ = reply.send(result.map_err(|error| {
                                eprintln!("storage query failed: {error}");
                                Error::Unavailable
                            }));
                        }));
                    }
                    Err(error) => {
                        eprintln!("storage query preparation failed: {error}");
                        let _ = reply.send(Err(Error::Unavailable));
                    }
                }
                continue;
            }
            Some(Command::Admin(action, reply)) => {
                let modifying = matches!(action, Action::Confirm(_) | Action::Viewed(_));
                match admin::execute(backend.as_mut(), &projection, &rules, &mut pending, action)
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
        match backend.append(&projection, event, &rules).await {
            Ok(Ok(outcome)) => {
                if outcome.history_reconciled {
                    pending = None;
                }
                let _ = reply.send(Ok(outcome.receipt));
            }
            Ok(Err(error)) => {
                let _ = reply.send(Err(error));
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
}
