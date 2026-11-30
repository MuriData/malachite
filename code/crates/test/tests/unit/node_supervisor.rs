//! Tests for the `Node` supervisor's safety/liveness policy against the real
//! `Wal` actor. They wire up only the minimum a Node needs to observe a child
//! failure (plus a real WAL for the thread-panic case), so they run in the
//! regular unit-test profile without the integration framework.

use std::time::Duration;

use bytes::Bytes;
use ractor::{Actor, ActorRef};
use tempfile::TempDir;
use tokio::sync::{oneshot, watch};

use arc_malachitebft_test::codec::proto::ProtobufCodec;
use arc_malachitebft_test::{Address, Height, Signature, TestContext, Value, Vote};

use malachitebft_codec::Codec;
use malachitebft_core_consensus::Input;
use malachitebft_core_types::{NilOrVal, Round, SignedVote};
use malachitebft_engine::node::{EngineStop, Node, NodeRef};
use malachitebft_engine::wal::{Msg as WalMsg, Wal, WalRef, WalWorker};
use malachitebft_metrics::{Metrics, SharedRegistry};

/// A codec that decodes via [`ProtobufCodec`] but panics on every encode.
/// Asking the WAL to persist any codec-encoded entry (e.g. a vote) therefore
/// panics the worker thread — the failure this test exercises — independently
/// of which entry types the WAL currently chooses to persist.
#[derive(Copy, Clone, Debug)]
struct PanickingCodec;

impl<T> Codec<T> for PanickingCodec
where
    ProtobufCodec: Codec<T>,
{
    type Error = <ProtobufCodec as Codec<T>>::Error;

    fn decode(&self, bytes: Bytes) -> Result<T, Self::Error> {
        ProtobufCodec.decode(bytes)
    }

    fn encode(&self, _msg: &T) -> Result<Bytes, Self::Error> {
        panic!("PanickingCodec: deliberate WAL encode panic");
    }
}

fn metrics_in_isolated_registry() -> Metrics {
    let registry = SharedRegistry::new(Default::default(), None);
    Metrics::register(&registry)
}

async fn spawn_node() -> (NodeRef, Metrics, watch::Receiver<Option<EngineStop>>) {
    let metrics = metrics_in_isolated_registry();
    let node = Node::new(metrics.clone(), tracing::Span::current());
    let stopped = node.stopped();
    let (node_ref, _) = node.spawn().await.expect("spawn Node");
    (node_ref, metrics, stopped)
}

async fn stop_reason(stopped: &mut watch::Receiver<Option<EngineStop>>) -> Option<EngineStop> {
    tokio::time::timeout(Duration::from_secs(5), stopped.wait_for(Option::is_some))
        .await
        .expect("the Node reports or exits within the timeout")
        .ok()
        .and_then(|reason| reason.clone())
}

async fn spawn_wal(node: NodeRef, path: std::path::PathBuf) -> (WalRef<TestContext>, WalWorker) {
    Wal::<TestContext, PanickingCodec>::spawn(
        &TestContext::default(),
        PanickingCodec,
        path,
        SharedRegistry::new(Default::default(), None),
        tracing::Span::current(),
        node,
    )
    .await
    .expect("spawn Wal")
}

/// A vote at height 1, which the WAL persists through the codec.
fn vote() -> Input<TestContext> {
    Input::Vote(SignedVote::new(
        Vote::new_prevote(
            Height::new(1),
            Round::new(0),
            NilOrVal::Val(Value::new(100).id()),
            Address::new([0; 20]),
        ),
        Signature::test(),
    ))
}

async fn wait_gauge(metrics: &Metrics, target: i64, timeout: Duration) -> bool {
    let deadline = tokio::time::Instant::now() + timeout;
    while tokio::time::Instant::now() < deadline {
        if metrics.node_safety_failure.get() == target {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    metrics.node_safety_failure.get() == target
}

/// A panic in the WAL worker thread must drive the Node into safety-hang. We
/// force the panic with a codec that panics on encode (see `PanickingCodec`),
/// then ask the WAL to persist a vote — which routes through the codec. The
/// Node must then enter safety-hang: `node_safety_failure` at 1, children
/// stopped, Node itself still alive.
#[tokio::test]
async fn wal_worker_thread_panic_triggers_node_safety_hang() {
    let (node, metrics, mut stopped) = spawn_node().await;

    let tmp = TempDir::new().expect("tempdir");
    let wal_path = tmp.path().join("wal");

    let (wal, worker) = spawn_wal(node.clone(), wal_path).await;
    wal.link(node.get_cell());

    // Drive the WAL to a specific height so Append is not rejected as
    // mismatched-height. `StartedHeight` returns any previously-persisted
    // entries; we don't care about them.
    let _started: Vec<_> = ractor::call!(wal, WalMsg::StartedHeight, Height::new(1))
        .expect("StartedHeight call")
        .expect("StartedHeight reply");

    // Append a vote: persisting it routes through the codec, which panics. The
    // worker catches the panic and casts `NodeMsg::SafetyFailure` before exiting.
    // We don't await the reply — the panic drops the reply channel.
    let (tx, _rx) = oneshot::channel();
    let append = WalMsg::Append(Height::new(1), vote(), ractor::RpcReplyPort::from(tx));
    wal.cast(append).expect("cast Append");

    assert!(
        wait_gauge(&metrics, 1, Duration::from_secs(5)).await,
        "node_safety_failure should flip to 1 after WAL worker panic"
    );
    match stop_reason(&mut stopped).await {
        Some(EngineStop::SafetyHang(reason)) => {
            assert!(reason.contains("WAL"), "reason was: {reason}")
        }
        other => panic!("expected a safety hang, got {other:?}"),
    }

    // The worker closed the log as it unwound.
    tokio::time::timeout(Duration::from_secs(5), worker.finished())
        .await
        .expect("the WAL worker should have exited after its panic");

    // The Node itself must remain alive. Give the supervisor a moment to process
    // the WAL actor's termination, then check it's still up.
    tokio::time::sleep(Duration::from_millis(200)).await;
    match node.wait(Some(Duration::from_millis(200))).await {
        Err(_) => { /* timeout = still alive, as expected */ }
        Ok(()) => panic!(
            "Node stopped after WAL thread panic; safety-hang must keep the \
             Node alive for operator inspection"
        ),
    }

    node.stop(None);
}

/// A WAL worker that panics while Consensus resets the log at the start of a height must hold
/// the engine. Consensus stops on a failed reset, which the Node takes for a stop that a restart
/// cures, so the WAL actor must not fail the reset of a worker that has gone: it reports the
/// safety failure itself and keeps the reset waiting. The resetter below stands in for
/// Consensus: it appends an entry that panics the worker, then resets the log and fails if the
/// reset does.
#[tokio::test]
async fn wal_worker_gone_during_a_reset_holds_the_engine() {
    use ractor::ActorProcessingErr;

    struct Resetter;
    #[derive(Debug)]
    struct Run;

    #[async_trait::async_trait]
    impl Actor for Resetter {
        type Msg = Run;
        type State = WalRef<TestContext>;
        type Arguments = WalRef<TestContext>;

        async fn pre_start(
            &self,
            _myself: ActorRef<Run>,
            wal: WalRef<TestContext>,
        ) -> Result<WalRef<TestContext>, ActorProcessingErr> {
            Ok(wal)
        }

        async fn handle(
            &self,
            _myself: ActorRef<Run>,
            _msg: Run,
            wal: &mut WalRef<TestContext>,
        ) -> Result<(), ActorProcessingErr> {
            let (tx, _rx) = oneshot::channel();
            wal.cast(WalMsg::Append(Height::new(1), vote(), tx.into()))?;
            match ractor::call!(wal, WalMsg::Reset, Height::new(2)) {
                Ok(Ok(())) => Ok(()),
                Ok(Err(e)) => Err(format!("wal reset failed: {e}").into()),
                Err(e) => Err(format!("wal reset failed: {e}").into()),
            }
        }
    }

    let (node, metrics, mut stopped) = spawn_node().await;
    let tmp = TempDir::new().expect("tempdir");
    let (wal, worker) = spawn_wal(node.clone(), tmp.path().join("wal")).await;
    wal.link(node.get_cell());
    let _started: Vec<_> = ractor::call!(wal, WalMsg::StartedHeight, Height::new(1))
        .expect("StartedHeight call")
        .expect("StartedHeight reply");
    let (resetter, _) = Actor::spawn(None, Resetter, wal.clone())
        .await
        .expect("spawn the resetter");
    resetter.link(node.get_cell());

    resetter.cast(Run).expect("cast Run");

    match stop_reason(&mut stopped).await {
        Some(EngineStop::SafetyHang(reason)) => {
            assert!(reason.contains("WAL"), "reason was: {reason}")
        }
        other => panic!("expected a safety hang, got {other:?}"),
    }
    tokio::time::timeout(Duration::from_secs(5), worker.finished())
        .await
        .expect("the WAL worker should have exited after its panic");
    assert!(
        resetter
            .wait(Some(Duration::from_millis(300)))
            .await
            .is_err(),
        "the reset of a gone worker must wait, not fail"
    );
    assert_eq!(metrics.node_safety_failure.get(), 1);
    match node.wait(Some(Duration::from_millis(200))).await {
        Err(_) => {}
        Ok(()) => panic!("Node stopped after the WAL worker died during a reset"),
    }

    node.stop(None);
}

/// Regression: a non-WAL child failing (we simulate with a dummy actor) must
/// be treated as a liveness event — the Node stops so the orchestrator can
/// restart the process, and the safety gauge does NOT flip.
#[tokio::test]
async fn non_wal_child_failure_stops_node_without_touching_safety_gauge() {
    use ractor::{ActorProcessingErr, SupervisionEvent};

    struct FailingChild;
    #[derive(Debug)]
    struct Crash;

    #[async_trait::async_trait]
    impl Actor for FailingChild {
        type Msg = Crash;
        type State = ();
        type Arguments = ();

        async fn pre_start(
            &self,
            _myself: ActorRef<Crash>,
            _args: (),
        ) -> Result<(), ActorProcessingErr> {
            Ok(())
        }

        async fn handle(
            &self,
            _myself: ActorRef<Crash>,
            _msg: Crash,
            _state: &mut (),
        ) -> Result<(), ActorProcessingErr> {
            Err(eyre::eyre!("simulated non-WAL child crash").into())
        }

        async fn handle_supervisor_evt(
            &self,
            _myself: ActorRef<Crash>,
            _evt: SupervisionEvent,
            _state: &mut (),
        ) -> Result<(), ActorProcessingErr> {
            Ok(())
        }
    }

    let (node, metrics, mut stopped) = spawn_node().await;
    let (child_ref, _) = Actor::spawn(None, FailingChild, ())
        .await
        .expect("spawn child");
    child_ref.link(node.get_cell());

    child_ref.cast(Crash).expect("cast Crash");

    // The supervisor should react by stopping the Node for orchestrator restart.
    node.wait(Some(Duration::from_secs(2)))
        .await
        .expect("Node should stop after non-safety child failure");

    // The safety gauge stays at 0 — a restart is safe for liveness failures.
    assert_eq!(
        metrics.node_safety_failure.get(),
        0,
        "liveness path must not flip node_safety_failure"
    );
    match stop_reason(&mut stopped).await {
        Some(EngineStop::Stopped(reason)) => {
            assert!(
                reason.contains("simulated non-WAL child crash"),
                "reason was: {reason}"
            )
        }
        other => panic!("expected a liveness stop, got {other:?}"),
    }
}
