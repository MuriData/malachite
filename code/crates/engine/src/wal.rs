use std::io;
use std::marker::PhantomData;
use std::path::PathBuf;

use eyre::eyre;
use ractor::{async_trait, Actor, ActorProcessingErr, ActorRef, RpcReplyPort, SpawnErr};
use tokio::sync::{mpsc, oneshot, watch};
use tracing::{debug, error, info, warn};

use malachitebft_core_consensus::Input;
use malachitebft_core_types::{Context, Height};
use malachitebft_metrics::SharedRegistry;
use malachitebft_wal as wal;

use crate::node::{NodeMsg, NodeRef};

mod entry;
mod iter;
mod thread;

pub use entry::WalCodec;
pub use entry::{decode_entry, encode_entry};
pub use iter::log_entries;

pub type WalRef<Ctx> = ActorRef<Msg<Ctx>>;

pub struct Wal<Ctx, Codec> {
    span: tracing::Span,
    _marker: PhantomData<(Ctx, Codec)>,
}

impl<Ctx, Codec> Wal<Ctx, Codec>
where
    Ctx: Context,
    Codec: WalCodec<Ctx>,
{
    pub fn new(span: tracing::Span) -> Self {
        Self {
            span,
            _marker: PhantomData,
        }
    }

    /// Spawns the WAL actor on the log at `path`, and returns it with its worker thread, which
    /// owns the log and can outlive the actor.
    pub async fn spawn(
        _ctx: &Ctx,
        codec: Codec,
        path: PathBuf,
        _metrics: SharedRegistry,
        span: tracing::Span,
        node: NodeRef,
    ) -> Result<(WalRef<Ctx>, WalWorker), SpawnErr> {
        let (running, worker) = WalWorker::new();
        let args = Args {
            path,
            codec,
            node,
            running,
        };
        let (actor_ref, _) = Actor::spawn(None, Self::new(span), args).await?;
        Ok((actor_ref, worker))
    }
}

/// The worker thread of a [`Wal`] actor, which owns the log file and performs the actor's
/// operations on it, one at a time.
///
/// The worker exits once its actor has stopped, however it stopped: it finishes the operation it
/// is performing and closes the log file. Ractor kills the children of a stopping actor, such as
/// the [`Node`](crate::node::Node), and a killed actor skips `post_stop`, so the worker can still
/// be writing to the log after the actor and its node are gone. Wait for it before the log is
/// read or opened again, as by a node started again in the same process.
#[derive(Clone, Debug)]
pub struct WalWorker {
    /// Closed when the worker drops its sender as it exits, once it has closed the log file.
    running: watch::Receiver<()>,
}

impl WalWorker {
    fn new() -> (watch::Sender<()>, Self) {
        let (running, receiver) = watch::channel(());
        (running, Self { running: receiver })
    }

    /// Returns whether the worker has exited, having closed the log file.
    pub fn is_finished(&self) -> bool {
        self.running.has_changed().is_err()
    }

    /// Waits until the worker has exited, having closed the log file.
    pub async fn finished(&self) {
        let mut running = self.running.clone();
        // The worker sends nothing, so this returns once its sender is dropped.
        while running.changed().await.is_ok() {}
    }
}

pub type WalReply<T> = RpcReplyPort<eyre::Result<T>>;

pub enum Msg<Ctx: Context> {
    StartedHeight(Ctx::Height, WalReply<Vec<io::Result<Input<Ctx>>>>),
    Reset(Ctx::Height, WalReply<()>),
    Append(Ctx::Height, Input<Ctx>, WalReply<()>),
    Flush(WalReply<()>),
    Dump,
}

pub struct Args<Codec> {
    pub path: PathBuf,
    pub codec: Codec,
    pub node: NodeRef,
    /// The sender of the [`WalWorker`] that [`Wal::spawn`] returns, which the worker thread drops
    /// as it exits.
    running: watch::Sender<()>,
}

pub struct State<Ctx: Context> {
    height: Ctx::Height,
    wal_sender: mpsc::Sender<self::thread::WalMsg<Ctx>>,
    /// The Node, told of a safety failure when the worker thread has gone.
    node: NodeRef,
    _handle: std::thread::JoinHandle<()>,
}

impl<Ctx, Codec> Wal<Ctx, Codec>
where
    Ctx: Context,
    Codec: WalCodec<Ctx>,
{
    async fn handle_msg(
        &self,
        _myself: WalRef<Ctx>,
        msg: Msg<Ctx>,
        state: &mut State<Ctx>,
    ) -> Result<(), ActorProcessingErr> {
        match msg {
            Msg::StartedHeight(height, reply_to) => {
                if state.height == height {
                    debug!(%height, "WAL already at height, returning empty entries");
                    reply_to
                        .send(Ok(Vec::new()))
                        .map_err(|e| eyre!("Failed to send reply: {e}"))?;
                    return Ok(());
                }

                state.height = height;

                self.started_height(state, height, reply_to).await?;
            }

            Msg::Reset(height, reply_to) => {
                state.height = height;

                self.reset(state, height, reply_to).await?;
            }

            Msg::Append(height, entry, reply_to) => {
                if height != state.height {
                    warn!(
                        wal.height = %state.height, entry.height = %height,
                        "Ignoring append, mismatched height: {entry:?}"
                    );

                    reply_to
                        .send(Ok(()))
                        .map_err(|e| eyre!("Failed to send reply: {e}"))?;
                } else {
                    self.write_log(state, entry, reply_to).await?;
                }
            }

            Msg::Flush(reply_to) => {
                self.flush_log(state, reply_to).await?;
            }

            Msg::Dump => {
                state.wal_sender.send(self::thread::WalMsg::Dump).await?;
            }
        }

        Ok(())
    }

    /// Reports that the worker thread has gone and parks the actor for good, holding
    /// `reply_to`.
    ///
    /// The worker died before or during the operation, so the log is in an unknown state and a
    /// restart could sign twice. Dropping `reply_to` would fail the caller, and Consensus stops
    /// on a failed WAL reset or fetch, which the Node takes for a stop that a restart cures, and
    /// it would do so before the safety failure reached the Node. Holding it keeps the caller
    /// waiting until the engine is killed.
    async fn worker_gone<T>(
        state: &State<Ctx>,
        reply_to: WalReply<T>,
    ) -> Result<(), ActorProcessingErr> {
        error!("WAL worker has gone: reporting a safety failure");
        // The Node is gone only if the engine is, and then nothing waits for the reply.
        let _ = state
            .node
            .cast(NodeMsg::SafetyFailure("WAL worker gone".to_string()));
        let _reply_to = reply_to;
        match std::future::pending::<std::convert::Infallible>().await {}
    }

    async fn reset(
        &self,
        state: &mut State<Ctx>,
        height: Ctx::Height,
        reply_to: WalReply<()>,
    ) -> Result<(), ActorProcessingErr> {
        let (tx, rx) = oneshot::channel();

        if state
            .wal_sender
            .send(self::thread::WalMsg::Reset(height, tx))
            .await
            .is_err()
        {
            return Self::worker_gone(state, reply_to).await;
        }

        let Ok(result) = rx.await else {
            return Self::worker_gone(state, reply_to).await;
        };

        reply_to
            .send(result)
            .map_err(|e| eyre!("Failed to send reply: {e}"))?;

        Ok(())
    }

    async fn started_height(
        &self,
        state: &mut State<Ctx>,
        height: Ctx::Height,
        reply_to: WalReply<Vec<io::Result<Input<Ctx>>>>,
    ) -> Result<(), ActorProcessingErr> {
        let (tx, rx) = oneshot::channel();

        if state
            .wal_sender
            .send(self::thread::WalMsg::StartedHeight(height, tx))
            .await
            .is_err()
        {
            return Self::worker_gone(state, reply_to).await;
        }

        let Ok(to_replay) = rx.await else {
            return Self::worker_gone(state, reply_to).await;
        };

        reply_to
            .send(to_replay)
            .map_err(|e| eyre!("Failed to send reply: {e}"))?;

        Ok(())
    }

    async fn write_log(
        &self,
        state: &mut State<Ctx>,
        entry: Input<Ctx>,
        reply_to: WalReply<()>,
    ) -> Result<(), ActorProcessingErr> {
        let (tx, rx) = oneshot::channel();

        if state
            .wal_sender
            .send(self::thread::WalMsg::Append(entry, tx))
            .await
            .is_err()
        {
            return Self::worker_gone(state, reply_to).await;
        }

        let Ok(result) = rx.await else {
            return Self::worker_gone(state, reply_to).await;
        };

        reply_to
            .send(result)
            .map_err(|e| eyre!("Failed to send reply: {e}"))?;

        Ok(())
    }

    async fn flush_log(
        &self,
        state: &mut State<Ctx>,
        reply_to: WalReply<()>,
    ) -> Result<(), ActorProcessingErr> {
        let (tx, rx) = oneshot::channel();

        if state
            .wal_sender
            .send(self::thread::WalMsg::Flush(tx))
            .await
            .is_err()
        {
            return Self::worker_gone(state, reply_to).await;
        }

        let Ok(result) = rx.await else {
            return Self::worker_gone(state, reply_to).await;
        };

        reply_to
            .send(result)
            .map_err(|e| eyre!("Failed to send reply: {e}"))?;

        Ok(())
    }
}

#[async_trait]
impl<Ctx, Codec> Actor for Wal<Ctx, Codec>
where
    Ctx: Context,
    Codec: WalCodec<Ctx>,
{
    type Msg = Msg<Ctx>;
    type Arguments = Args<Codec>;
    type State = State<Ctx>;

    #[tracing::instrument(
        name = "wal.pre_start",
        parent = &self.span,
        skip_all,
    )]
    async fn pre_start(
        &self,
        _myself: WalRef<Ctx>,
        args: Self::Arguments,
    ) -> Result<Self::State, ActorProcessingErr> {
        let log = wal::Log::open(&args.path)?;
        info!("Opened WAL at {}", args.path.display());

        let (tx, rx) = mpsc::channel(100);

        // Spawn a system thread to perform blocking WAL operations.
        // It holds a NodeRef to signal a safety failure if it panics —
        // otherwise the WAL actor would outlive its dead worker and stall
        // consensus silently.
        let handle = self::thread::spawn(
            self.span.clone(),
            log,
            args.codec,
            rx,
            args.node.clone(),
            args.running,
        );

        Ok(State {
            height: Ctx::Height::ZERO,
            wal_sender: tx,
            node: args.node,
            _handle: handle,
        })
    }

    #[tracing::instrument(
        name = "wal",
        parent = &self.span,
        skip_all,
        fields(height = %span_height(state.height, &msg)),
    )]
    async fn handle(
        &self,
        myself: WalRef<Ctx>,
        msg: Self::Msg,
        state: &mut Self::State,
    ) -> Result<(), ActorProcessingErr> {
        if let Err(e) = self.handle_msg(myself, msg, state).await {
            error!("Failed to handle WAL message: {e}");
        }

        Ok(())
    }

    #[tracing::instrument(
        name = "wal.post_stop",
        parent = &self.span,
        skip_all,
        fields(height = %state.height),
    )]
    async fn post_stop(
        &self,
        _: WalRef<Ctx>,
        state: &mut Self::State,
    ) -> Result<(), ActorProcessingErr> {
        info!("Shutting down WAL");

        let _ = state.wal_sender.send(self::thread::WalMsg::Shutdown).await;

        Ok(())
    }
}

/// Use the height we are about to start instead of the current height
/// for the tracing span of the WAL actor when starting a new height.
fn span_height<Ctx: Context>(height: Ctx::Height, msg: &Msg<Ctx>) -> Ctx::Height {
    if let Msg::StartedHeight(h, _) = msg {
        *h
    } else {
        height
    }
}
