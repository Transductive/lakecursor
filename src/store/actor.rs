use super::{Action, Backend, CapacityExceeded, Command, Error, Model, Pending, Policy, admin};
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
                if let Some(reply) = shutdown {
                    let _ = reply.send(());
                }
                break;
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
}
