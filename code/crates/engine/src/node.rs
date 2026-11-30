use async_trait::async_trait;
use ractor::{Actor, ActorProcessingErr, ActorRef, SupervisionEvent};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tracing::{error, info, warn};

use malachitebft_metrics::Metrics;

/// Messages handled by the [`Node`] supervisor.
///
/// Kept non-generic so [`NodeRef`] can be passed to components that do not
/// otherwise carry a `Ctx` parameter (e.g. the WAL worker thread).
#[derive(Debug)]
pub enum NodeMsg {
    /// A safety-critical failure (e.g. WAL write failure, WAL worker panic).
    /// The Node stops all children and hangs — auto-restart would risk
    /// double-signing. The payload is a human-readable reason for logs.
    ///
    /// NB: this arrives as a message, which ractor polls at lower priority
    /// than child-termination supervision events. The Node therefore stops
    /// for a child's failure or termination only through a [`ChildEnded`]
    /// message it sends itself, queued behind the safety failures already
    /// sent to it, so a component that reports a safety failure and then
    /// fails still leaves the Node in its safety hang. The WAL actor reports
    /// a worker that has gone and then parks holding its reply, and
    /// Consensus hangs rather than fails, so neither ends on a liveness path
    /// for a safety failure.
    SafetyFailure(String),
    /// A child failed or terminated: the Node stops itself unless a safety
    /// failure queued before this message put it in its safety hang. Only the
    /// Node sends it, to itself.
    ChildEnded(ChildEnded),
}

/// The end of a child that the [`Node`] stops for, which only the Node builds.
#[derive(Debug)]
pub struct ChildEnded {
    reason: String,
}

pub type NodeRef = ActorRef<NodeMsg>;

/// Why the [`Node`] stopped its children, which ends the engine.
///
/// An application that sees the engine end can tell from it whether a restart is safe.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EngineStop {
    /// A component reported a safety-critical failure ([`NodeMsg::SafetyFailure`]): the Node
    /// stopped its children and stays alive, and a restart could sign twice. The payload is the
    /// first reason reported.
    SafetyHang(String),
    /// A child actor failed or terminated: the Node stopped itself, so that an orchestrator can
    /// restart the process. The payload names the child and its reason.
    Stopped(String),
}

pub struct Node {
    metrics: Metrics,
    span: tracing::Span,
    stopped: watch::Sender<Option<EngineStop>>,
}

pub struct NodeState {
    /// When `true`, the Node is in the safety-hang state: children are being
    /// stopped, the Node stays alive for operator investigation, and further
    /// supervisor events are logged but do not trigger an exit.
    safety_hang: bool,
    /// When `true`, the Node is already stopping, so child failures are part of
    /// teardown and should not re-enter the liveness restart path.
    shutting_down: bool,
}

impl Node {
    pub fn new(metrics: Metrics, span: tracing::Span) -> Self {
        Self {
            metrics,
            span,
            stopped: watch::Sender::new(None),
        }
    }

    /// Returns a receiver of the reason why the Node stopped its children.
    ///
    /// It holds `None` until the Node enters its safety hang or stops itself after a child's
    /// failure or termination, and the reason from then on. Its sender is dropped when the Node
    /// actor exits, so a receiver waiting for a reason returns an error if the Node was stopped
    /// from outside, for instance through its [`NodeRef`], without one.
    pub fn stopped(&self) -> watch::Receiver<Option<EngineStop>> {
        self.stopped.subscribe()
    }

    /// Records the first reason the Node stops for.
    ///
    /// A liveness stop is recorded only as the Node stops itself, after the safety failures
    /// queued before it, and the Node handles no message after it, so a recorded reason is
    /// final: an application never reads a stop that later turns into a safety hang.
    fn record_stop(&self, stop: EngineStop) {
        self.stopped.send_if_modified(|current| {
            if current.is_some() {
                return false;
            }
            *current = Some(stop);
            true
        });
    }

    /// Stops the Node for a child's end once the messages already sent to it have been handled.
    ///
    /// Ractor handles supervision events before messages, so stopping at once would drop a
    /// safety failure that the child, or another component, reported before the child ended.
    fn stop_after_queued(myself: &NodeRef, reason: String) -> Result<(), ActorProcessingErr> {
        myself.cast(NodeMsg::ChildEnded(ChildEnded { reason }))?;
        Ok(())
    }

    pub async fn spawn(self) -> Result<(NodeRef, JoinHandle<()>), ractor::SpawnErr> {
        Actor::spawn(None, self, ()).await
    }
}

#[async_trait]
impl Actor for Node {
    type Msg = NodeMsg;
    type State = NodeState;
    type Arguments = ();

    async fn pre_start(
        &self,
        _myself: NodeRef,
        _args: (),
    ) -> Result<Self::State, ActorProcessingErr> {
        // Child actors link themselves to the Node via `child.link(node.get_cell())`
        // after the Node is spawned, so there is no per-child wiring here.
        Ok(NodeState {
            safety_hang: false,
            shutting_down: false,
        })
    }

    #[tracing::instrument(name = "node", parent = &self.span, skip_all)]
    async fn handle(
        &self,
        myself: NodeRef,
        msg: Self::Msg,
        state: &mut Self::State,
    ) -> Result<(), ActorProcessingErr> {
        match msg {
            NodeMsg::SafetyFailure(reason) => {
                if state.safety_hang {
                    // Already hanging; log the extra reason but don't re-stop children.
                    warn!(
                        reason = %reason,
                        "Additional safety failure reported while already in safety-hang state"
                    );
                    return Ok(());
                }

                error!(reason = %reason, "Safety-critical failure detected");
                error!(
                    "Entering safety-hang state: stopping all children, \
                     Node remains alive — operator intervention required before restart"
                );

                state.safety_hang = true;
                self.metrics.set_safety_failure();
                self.record_stop(EngineStop::SafetyHang(reason.clone()));

                // Stop children but not the Node, so the process stays alive for
                // inspection. The resulting supervisor events are absorbed by the
                // `safety_hang` branch in `handle_supervisor_evt`.
                myself.get_cell().stop_children(Some(reason));

                Ok(())
            }

            NodeMsg::ChildEnded(ChildEnded { reason }) => {
                if state.safety_hang {
                    info!(
                        reason = %reason,
                        "Child ended after a safety failure reported before it: staying in safety-hang"
                    );
                    return Ok(());
                }

                self.record_stop(EngineStop::Stopped(reason.clone()));
                myself.stop(Some(reason));

                Ok(())
            }
        }
    }

    #[tracing::instrument(name = "node", parent = &self.span, skip_all)]
    async fn handle_supervisor_evt(
        &self,
        myself: NodeRef,
        evt: SupervisionEvent,
        state: &mut Self::State,
    ) -> Result<(), ActorProcessingErr> {
        match evt {
            SupervisionEvent::ActorStarted(cell) => {
                info!(actor = %cell.get_id(), "Actor has started");
                Ok(())
            }

            SupervisionEvent::ActorTerminated(cell, _state, reason) => {
                let reason_str = reason.unwrap_or_default();

                if state.safety_hang {
                    // Children we asked to stop during safety-hang: log and stay.
                    info!(
                        actor = %cell.get_id(), reason = %reason_str,
                        "Actor terminated during safety-hang (expected)"
                    );
                    return Ok(());
                }

                if state.shutting_down {
                    info!(
                        actor = %cell.get_id(), reason = %reason_str,
                        "Actor terminated during Node shutdown (expected)"
                    );
                    return Ok(());
                }

                warn!(
                    actor = %cell.get_id(), reason = %reason_str,
                    "Actor terminated — stopping Node to trigger orchestrator restart"
                );

                // Liveness path: stop the Node so the orchestrator can restart
                // the process cleanly.
                state.shutting_down = true;

                let reason = format!("child actor terminated: {} ({reason_str})", cell.get_id());
                Self::stop_after_queued(&myself, reason)
            }

            SupervisionEvent::ActorFailed(cell, error) => {
                if state.safety_hang {
                    info!(
                        actor = %cell.get_id(), error = %error,
                        "Actor failed during safety-hang (expected)"
                    );
                    return Ok(());
                }

                if state.shutting_down {
                    info!(
                        actor = %cell.get_id(), error = %error,
                        "Actor failed during Node shutdown (expected)"
                    );
                    return Ok(());
                }

                error!(
                    actor = %cell.get_id(), error = %error,
                    "Actor failed — stopping Node to trigger orchestrator restart"
                );

                state.shutting_down = true;

                let reason = format!("child actor failed: {} ({error})", cell.get_id());
                Self::stop_after_queued(&myself, reason)
            }

            SupervisionEvent::ProcessGroupChanged(_) => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use malachitebft_metrics::SharedRegistry;
    use ractor::concurrency::sleep;
    use ractor::{Actor, ActorProcessingErr, ActorRef};

    use super::*;

    /// Minimal child actor used to exercise the Node's supervisor policy.
    ///
    /// `Msg::Panic`  — return an error from `handle` so the actor transitions
    /// to `ActorFailed`.
    /// `Msg::Stop`   — call `myself.stop(...)`, driving an `ActorTerminated`
    /// supervisor event.
    struct Child;

    #[derive(Debug)]
    enum ChildMsg {
        Panic(String),
        Stop(String),
        /// Report a safety failure to the Node, then fail, as a component whose failed
        /// operation both reports and errors.
        ReportThenPanic(NodeRef, String),
    }

    #[async_trait]
    impl Actor for Child {
        type Msg = ChildMsg;
        type State = ();
        type Arguments = ();

        async fn pre_start(
            &self,
            _myself: ActorRef<Self::Msg>,
            _args: (),
        ) -> Result<Self::State, ActorProcessingErr> {
            Ok(())
        }

        async fn handle(
            &self,
            myself: ActorRef<Self::Msg>,
            msg: Self::Msg,
            _state: &mut Self::State,
        ) -> Result<(), ActorProcessingErr> {
            match msg {
                ChildMsg::Panic(reason) => Err(eyre::eyre!("{reason}").into()),
                ChildMsg::Stop(reason) => {
                    myself.stop(Some(reason));
                    Ok(())
                }
                ChildMsg::ReportThenPanic(node, reason) => {
                    node.cast(NodeMsg::SafetyFailure(reason.clone()))?;
                    Err(eyre::eyre!("{reason}").into())
                }
            }
        }
    }

    async fn spawn_node_with_child() -> (NodeRef, ActorRef<ChildMsg>, Metrics) {
        let (node_ref, child_ref, metrics, _) = spawn_watched_node_with_child().await;
        (node_ref, child_ref, metrics)
    }

    async fn spawn_watched_node_with_child() -> (
        NodeRef,
        ActorRef<ChildMsg>,
        Metrics,
        watch::Receiver<Option<EngineStop>>,
    ) {
        // Use an isolated registry per test so the gauge starts at 0.
        let registry = SharedRegistry::new(Default::default(), None);
        let metrics = Metrics::register(&registry);

        let node = Node::new(metrics.clone(), tracing::Span::current());
        let stopped = node.stopped();
        let (node_ref, _) = node.spawn().await.expect("spawn Node");

        let (child_ref, _) = Actor::spawn(None, Child, ()).await.expect("spawn Child");
        child_ref.link(node_ref.get_cell());

        (node_ref, child_ref, metrics, stopped)
    }

    async fn stop_reason(stopped: &mut watch::Receiver<Option<EngineStop>>) -> Option<EngineStop> {
        tokio::time::timeout(Duration::from_secs(2), stopped.wait_for(Option::is_some))
            .await
            .expect("the Node reports or exits within the timeout")
            .ok()
            .and_then(|reason| reason.clone())
    }

    #[tokio::test]
    async fn child_failure_reports_a_stop() {
        let (node, child, _metrics, mut stopped) = spawn_watched_node_with_child().await;

        child
            .cast(ChildMsg::Panic("liveness test".into()))
            .expect("cast Panic");

        match stop_reason(&mut stopped).await {
            Some(EngineStop::Stopped(reason)) => {
                assert!(reason.contains("liveness test"), "reason was: {reason}")
            }
            other => panic!("expected a liveness stop, got {other:?}"),
        }
        node.wait(Some(Duration::from_secs(2)))
            .await
            .expect("Node should stop within the timeout");
    }

    #[tokio::test]
    async fn child_termination_reports_a_stop() {
        let (node, child, _metrics, mut stopped) = spawn_watched_node_with_child().await;

        child
            .cast(ChildMsg::Stop("clean shutdown of child".into()))
            .expect("cast Stop");

        match stop_reason(&mut stopped).await {
            Some(EngineStop::Stopped(reason)) => {
                assert!(
                    reason.contains("clean shutdown of child"),
                    "reason was: {reason}"
                )
            }
            other => panic!("expected a liveness stop, got {other:?}"),
        }
        node.wait(Some(Duration::from_secs(2)))
            .await
            .expect("Node should stop within the timeout");
    }

    #[tokio::test]
    async fn safety_failure_reports_a_safety_hang_and_keeps_the_first_reason() {
        let (node, child, _metrics, mut stopped) = spawn_watched_node_with_child().await;

        node.cast(NodeMsg::SafetyFailure("first".into()))
            .expect("cast first");
        assert_eq!(
            stop_reason(&mut stopped).await,
            Some(EngineStop::SafetyHang("first".into()))
        );

        node.cast(NodeMsg::SafetyFailure("second".into()))
            .expect("cast second");
        child
            .wait(Some(Duration::from_secs(2)))
            .await
            .expect("child should be stopped");
        sleep(Duration::from_millis(50)).await;
        assert_eq!(
            *stopped.borrow(),
            Some(EngineStop::SafetyHang("first".into())),
            "neither a second safety failure nor the stopped child replaces the reason"
        );

        node.stop(None);
    }

    #[tokio::test]
    async fn a_safety_failure_reported_before_a_child_fails_holds_the_node() {
        let (node, child, metrics, mut stopped) = spawn_watched_node_with_child().await;

        child
            .cast(ChildMsg::ReportThenPanic(
                node.clone(),
                "WAL worker gone".into(),
            ))
            .expect("cast ReportThenPanic");

        assert_eq!(
            stop_reason(&mut stopped).await,
            Some(EngineStop::SafetyHang("WAL worker gone".into())),
            "the child's failure, handled first, must not stop the Node for liveness"
        );
        sleep(Duration::from_millis(100)).await;
        assert_eq!(
            *stopped.borrow(),
            Some(EngineStop::SafetyHang("WAL worker gone".into()))
        );
        assert_eq!(metrics.node_safety_failure.get(), 1);
        match node.wait(Some(Duration::from_millis(200))).await {
            Err(_) => {}
            Ok(()) => panic!("Node must stay in its safety hang"),
        }

        node.stop(None);
    }

    #[tokio::test]
    async fn a_node_stopped_from_outside_reports_no_reason() {
        let (node, _child, _metrics, mut stopped) = spawn_watched_node_with_child().await;

        node.stop(None);

        assert_eq!(stop_reason(&mut stopped).await, None);
    }

    #[tokio::test]
    async fn child_failure_stops_node_and_leaves_metric_zero() {
        let (node, child, metrics) = spawn_node_with_child().await;

        // Force the child to fail; supervisor should treat this as a liveness
        // failure and stop the Node so the orchestrator can restart.
        child
            .cast(ChildMsg::Panic("liveness test".into()))
            .expect("cast Panic");

        node.wait(Some(Duration::from_secs(2)))
            .await
            .expect("Node should stop within the timeout");

        // Liveness path must NOT set the safety_failure gauge.
        assert_eq!(
            metrics.node_safety_failure.get(),
            0,
            "liveness failure must not flip node_safety_failure"
        );
    }

    #[tokio::test]
    async fn child_termination_stops_node() {
        let (node, child, _metrics) = spawn_node_with_child().await;

        child
            .cast(ChildMsg::Stop("clean shutdown of child".into()))
            .expect("cast Stop");

        node.wait(Some(Duration::from_secs(2)))
            .await
            .expect("Node should stop after any unexpected child termination");
    }

    #[tokio::test]
    async fn child_failure_during_node_shutdown_does_not_stop_node_again() {
        let registry = SharedRegistry::new(Default::default(), None);
        let metrics = Metrics::register(&registry);
        let node_actor = Node::new(metrics.clone(), tracing::Span::current());
        let (node_ref, _) = Node::new(metrics.clone(), tracing::Span::current())
            .spawn()
            .await
            .expect("spawn Node");
        let (child_ref, _) = Actor::spawn(None, Child, ()).await.expect("spawn Child");

        let mut state = NodeState {
            safety_hang: false,
            shutting_down: true,
        };

        node_actor
            .handle_supervisor_evt(
                node_ref.clone(),
                SupervisionEvent::ActorFailed(
                    child_ref.get_cell(),
                    eyre::eyre!("late shutdown failure").into(),
                ),
                &mut state,
            )
            .await
            .expect("handle supervisor event");

        match node_ref.wait(Some(Duration::from_millis(100))).await {
            Err(_) => {}
            Ok(()) => panic!("Node must stay alive after child failure during shutdown"),
        }

        assert_eq!(
            metrics.node_safety_failure.get(),
            0,
            "shutdown child failure must not flip node_safety_failure"
        );

        child_ref.stop(None);
        node_ref.stop(None);
    }

    #[tokio::test]
    async fn safety_failure_hangs_node_stops_children_and_sets_metric() {
        let (node, child, metrics) = spawn_node_with_child().await;

        node.cast(NodeMsg::SafetyFailure("test WAL failure".into()))
            .expect("cast SafetyFailure");

        // The Node should stop the child as part of entering safety-hang.
        child
            .wait(Some(Duration::from_secs(2)))
            .await
            .expect("child should be stopped by Node during safety-hang");

        // Metric flipped.
        assert_eq!(
            metrics.node_safety_failure.get(),
            1,
            "node_safety_failure gauge must be set on safety-hang"
        );

        // And the Node itself must still be alive — that's the whole point.
        // Wait briefly; `wait` should time out.
        match node.wait(Some(Duration::from_millis(200))).await {
            Err(_) => { /* timeout = still alive, as expected */ }
            Ok(()) => panic!("Node must NOT stop on SafetyFailure"),
        }

        // Cleanup.
        node.stop(None);
    }

    #[tokio::test]
    async fn safety_failure_is_idempotent() {
        let (node, child, metrics) = spawn_node_with_child().await;

        node.cast(NodeMsg::SafetyFailure("first".into()))
            .expect("cast first");

        // A second SafetyFailure after the first must not crash or reset state.
        // Give the first message a moment to process.
        sleep(Duration::from_millis(50)).await;
        node.cast(NodeMsg::SafetyFailure("second".into()))
            .expect("cast second");

        child
            .wait(Some(Duration::from_secs(2)))
            .await
            .expect("child should be stopped");

        assert_eq!(metrics.node_safety_failure.get(), 1);

        // Node still alive after two SafetyFailures.
        match node.wait(Some(Duration::from_millis(100))).await {
            Err(_) => {}
            Ok(()) => panic!("Node must stay alive across repeated SafetyFailures"),
        }

        node.stop(None);
    }

    #[tokio::test]
    async fn child_terminating_during_safety_hang_does_not_stop_node() {
        // Regression: once Node has entered safety-hang, stopping children is
        // expected — the supervisor event path must not fall through to the
        // liveness stop-Node logic, or we'd auto-restart after all.
        let (node, _child, _metrics) = spawn_node_with_child().await;

        node.cast(NodeMsg::SafetyFailure("entering hang".into()))
            .expect("cast SafetyFailure");

        // Wait long enough for the child's ActorTerminated event to reach the
        // Node's supervisor handler.
        sleep(Duration::from_millis(200)).await;

        match node.wait(Some(Duration::from_millis(100))).await {
            Err(_) => {}
            Ok(()) => panic!(
                "Node stopped after child terminated during safety-hang; \
                 supervisor did not honour safety_hang flag"
            ),
        }

        node.stop(None);
    }
}
