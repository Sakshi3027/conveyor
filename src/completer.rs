//! batches job completions. after the claim fix, the per-job `update` that
//! marks a job succeeded became the most frequent round trip in the system.
//! jobs finishing within the same moment now share one statement.
//!
//! workflow steps don't come through here: the workflow trigger locks the
//! workflow row, and one statement touching several workflows in no
//! particular order could deadlock with another doing the same.
use crate::store;
use sqlx::PgPool;
use tokio::sync::{mpsc, oneshot};
use uuid::Uuid;

type Reply = oneshot::Sender<Result<bool, String>>;
struct Done {
    id: Uuid,
    lease: Uuid,
    result: Option<serde_json::Value>,
    reply: Reply,
}

#[derive(Clone)]
pub struct Completer {
    tx: mpsc::Sender<Done>,
}

impl Completer {
    pub fn spawn(pool: PgPool, max_batch: usize) -> (Self, tokio::task::JoinHandle<()>) {
        let (tx, rx) = mpsc::channel(max_batch * 4);
        let task = tokio::spawn(run(pool, rx, max_batch));
        (Self { tx }, task)
    }

    /// same answer as store::complete: false means the lease was gone
    pub async fn complete(
        &self,
        id: Uuid,
        lease: Uuid,
        result: Option<serde_json::Value>,
    ) -> Result<bool, String> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(Done {
                id,
                lease,
                result,
                reply,
            })
            .await
            .map_err(|_| "completer stopped".to_string())?;
        rx.await
            .map_err(|_| "completer dropped the reply".to_string())?
    }
}

async fn run(pool: PgPool, mut rx: mpsc::Receiver<Done>, max_batch: usize) {
    let mut batch = Vec::with_capacity(max_batch);
    // wait for the first one, then take whatever else is already queued up.
    // no timer: under light load a batch is one job and nobody waits, under
    // heavy load the channel fills while the previous statement runs
    while rx.recv_many(&mut batch, max_batch).await > 0 {
        let rows: Vec<_> = batch
            .iter()
            .map(|d| (d.id, d.lease, d.result.clone()))
            .collect();
        metrics::histogram!("conveyor_completion_batch_size").record(rows.len() as f64);
        match store::complete_many(&pool, &rows).await {
            Ok(ok) => {
                let ok: std::collections::HashSet<_> = ok.into_iter().collect();
                for d in batch.drain(..) {
                    let _ = d.reply.send(Ok(ok.contains(&d.id)));
                }
            }
            Err(e) => {
                let msg = e.to_string();
                for d in batch.drain(..) {
                    let _ = d.reply.send(Err(msg.clone()));
                }
            }
        }
    }
}
