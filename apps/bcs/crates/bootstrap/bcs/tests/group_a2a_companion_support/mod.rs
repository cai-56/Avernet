//! Shared fixtures of the plan T9 companion (same-process functional
//! assembly of the FSM-Group-as-A2A-Agent surface).
//!
//! Discipline (plan T9 + the 2026-11-25 split):
//!
//! - the joint roles are REAL crate assemblies — CoordinationStore,
//!   StoreInboxProducer, StoreTaskFeed, StoreDispatch, StoreDispatchQueue,
//!   WorkerRuntime/WorkerProcessor, DispatchSupervisor, ConnectorEngine,
//!   DistGateway/StoreTaskReader over the strict-round spine — all built by
//!   `server::group_a2a_wiring::assemble_inprocess`, not rebuilt here;
//! - the downstream A2A objects are controllable fixtures — the
//!   protocol-allowed boundary: a journal that executes each remote start
//!   exactly once (idempotent dedupe replay) and completes on demand;
//! - the group catalog (directory + D0 policy) is the host-registered
//!   fixture pair the composition root injects in the same process;
//! - everything here is same-process functional evidence; nothing replaces
//!   the blocked(P) external persistent provider, cross-process crash
//!   matrix, MySQL acceptance or capacity certification.
#![allow(
    dead_code,
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "companion fixtures with joint assertions"
)]

use std::collections::{BTreeMap, HashMap};
use std::future::pending;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use async_trait::async_trait;
use bcs::GroupA2aConfig;
use bcs::server::group_a2a_wiring::{GroupA2aAssembly, GroupA2aHost, GroupA2aProvider};
use bcs_dist_model::*;
use bcs_domain::collaboration::{
    ProjectionPolicy, StateMachineDefaults, StateMachineDefinition, StateMachineGraphMode,
    StateMachineNodeDefinition, StateMachineNodeKind, StateMachineTransition,
};
use bcs_service_api::application::dist_gateway::{GatewayCaller, GroupGrantPolicy, GroupRoundGrants};
use bcs_service_api::application::principal::{BotActor, CallerContext};
use bcs_service_api::port::dist_agent::{
    AgentReadError, CancelOutcome, CallAuthority, DistAgentClientPort, DistGroupDirectoryPort,
    FrozenGroupDefinition, GroupDirectoryError, QueryOutcome, RemoteEventStream, RemoteQuery,
    SendOutcome, StableSendRequest,
};
use bcs_service_api::port::repo::distributed::group_round::{
    GroupRoundView, GroupStartRequest,
};
use bcs_service_api::port::repo::distributed::ownership::{
    HandoffOutcome, HandoffRequest, MemberRecord, ShardClaim,
};
use bcs_store_api::document::DocumentStorePlugin;
use bcs_test_support::store_model::Model;
use serde_json::{Value, json};

pub const TENANT: &str = "tenant-companion";
pub const PRINCIPAL: &str = "caller-companion";
pub const GROUP: &str = "grp-research-01";
pub const NODE_RESEARCH: &str = "research";
pub const NODE_REVIEW: &str = "review";
pub const POOL: &str = "companion-group-a2a";
pub const WORKFLOW_ID: &str = "wf-research";
pub const WORKFLOW_REVISION: &str = "1";
/// The strict session of the companion's two-node group: `s{shard}.g<16hex>`
/// — the group-entrance namespace the source isolation of the public
/// listing requires (`CreationSource::of_sid`), with the shard lettering
/// the KeyLayout derives shard ids from.
pub const SID: &str = "s01.g0123456789abcdef";

pub fn scope() -> TaskScope {
    // The production group scope of a bot caller: `scope_of(caller)` spells
    // the principal with the `bot:` namespace prefix (the listing's
    // source-isolation keys derive from this exact spelling).
    TaskScope {
        tenant: TenantId(TENANT.into()),
        principal: PrincipalId(format!("bot:{PRINCIPAL}")),
    }
}

pub fn sid() -> Sid {
    Sid(SID.into())
}

pub fn caller() -> GatewayCaller {
    GatewayCaller {
        tenant: TenantId(TENANT.into()),
        caller: CallerContext::Bot(BotActor {
            bot_uuid: PRINCIPAL.into(),
        }),
    }
}

pub fn group_id() -> GroupId {
    GroupId(GROUP.into())
}

fn now_ms() -> TimestampMillis {
    use bcs_dist_store::inbox::Clock as _;
    bcs_dist_store::inbox::SystemClock.now()
}

/// The authoritative dispatch identity of one node attempt: the ruling-1
/// spelling `<tid>.fsm:<generation>:<node>:<attempt>` — the same face the
/// supervisor, the queue and the held-dispatch port read.
pub fn node_did(tid: &Tid, generation: u64, node: &str) -> Did {
    Did(format!("{}.fsm:{generation}:{node}:1", tid.0))
}

// ---------------------------------------------------------------------------
// The published group catalog: a two-node workflow, its frozen definition,
// and the D0 host policy that publishes it.
// ---------------------------------------------------------------------------

fn node(id: &str, targets: &[&str], final_output: bool) -> StateMachineNodeDefinition {
    let transitions = if final_output {
        BTreeMap::new()
    } else {
        BTreeMap::from([("complete".to_string(), StateMachineTransition {
            display_name: None,
            targets: targets.iter().map(|t| t.to_string()).collect(),
            guard: None,
        })])
    };
    StateMachineNodeDefinition {
        kind: StateMachineNodeKind::BotTask,
        display_name: id.to_string(),
        loop_definition: None,
        assignee: None,
        notification: None,
        instruction: Some(format!("work on {id}")),
        output_contract: None,
        node_timeout_ms: Some(120_000),
        max_attempts: None,
        transitions,
        action: None,
        visibility: None,
        judge: None,
        final_output,
        extensions: serde_json::Map::new(),
    }
}

fn workflow() -> StateMachineDefinition {
    StateMachineDefinition {
        version: 1,
        graph_mode: StateMachineGraphMode::Acyclic,
        initial_node: None,
        input_schema: None,
        variables: BTreeMap::new(),
        events: BTreeMap::new(),
        projection: ProjectionPolicy::default(),
        defaults: StateMachineDefaults {
            node_timeout_ms: Some(120_000),
            max_attempts: 1,
        },
        human_input_channel: None,
        nodes: BTreeMap::from([
            (NODE_RESEARCH.to_string(), node(NODE_RESEARCH, &[NODE_REVIEW], false)),
            (NODE_REVIEW.to_string(), node(NODE_REVIEW, &[], true)),
        ]),
        extensions: serde_json::Map::new(),
    }
}

fn capabilities() -> DownstreamCapabilities {
    DownstreamCapabilities {
        idempotent_start: true,
        idempotent_input: true,
        query_by_request: true,
        query_by_task: true,
        // The companion drives the dispatch legs through the by-task /
        // by-request query polls; subscriptions stay off so the engine
        // never parks on a stream event the journal would have to serve.
        subscribe: false,
        resume_events: false,
        cancel: true,
        isolated_memory: true,
        persistent_dedupe: true,
    }
}

fn binding(node: &str) -> ParticipantBinding {
    ParticipantBinding {
        node: NodeId(node.into()),
        target: AgentBinding {
            agent: AgentId(format!("agent-{node}")),
            binding_version: BindingVersion("1".into()),
            credential_ref: CredentialRef("companion-credential".into()),
        },
        pool: PoolId(POOL.into()),
        capabilities: capabilities(),
    }
}

fn workflow_ref() -> WorkflowRef {
    WorkflowRef {
        definition_id: WORKFLOW_ID.into(),
        revision: WORKFLOW_REVISION.into(),
        digest: Digest("companion-workflow".into()),
    }
}

/// The host-registered group catalog (directory port): the frozen
/// publication of the two-node group and its workflow definition resolve
/// through the same seam the composition root injects.
pub struct Catalog;

#[async_trait]
impl DistGroupDirectoryPort for Catalog {
    async fn resolve(
        &self,
        _: &TaskScope,
        group: &GroupId,
    ) -> Result<FrozenGroupDefinition, GroupDirectoryError> {
        if group.0 != GROUP {
            return Err(GroupDirectoryError::NotFound);
        }
        Ok(FrozenGroupDefinition {
            group: group.clone(),
            workflow: workflow_ref(),
            participants: vec![binding(NODE_RESEARCH), binding(NODE_REVIEW)],
            limits: SessionLimits {
                max_queued_tasks: 16,
                max_task_steps: 512,
                task_timeout_millis: 600_000,
                max_inline_bytes: 65_536,
            },
        })
    }
    async fn load_workflow(
        &self,
        _: &TaskScope,
        _: &WorkflowRef,
    ) -> Result<bcs_domain::collaboration::StateMachineDefinition, GroupDirectoryError> {
        Ok(workflow())
    }
}

/// The host-registered D0 driver: this group is published, invocable,
/// readable and cancelable for the companion's caller.
pub struct AllowPolicy;

#[async_trait]
impl GroupGrantPolicy for AllowPolicy {
    async fn grants(&self, _: &GatewayCaller, _: &GroupId) -> GroupRoundGrants {
        GroupRoundGrants {
            published: true,
            invoke: true,
            read: true,
            cancel: true,
        }
    }
}

// ---------------------------------------------------------------------------
// In-process Worker peer transport of the handoff lane (the same
// Weak-registry the Singlebox worker story uses; peers hand off through
// the runtime application service of the registered incarnation).
// ---------------------------------------------------------------------------

#[derive(Default)]
pub struct Peers(Mutex<HashMap<String, Weak<bcs_dist_worker::WorkerRuntime>>>);

impl Peers {
    fn peer_of(&self, incarnation: &str) -> Option<Arc<bcs_dist_worker::WorkerRuntime>> {
        self.0
            .lock()
            .unwrap()
            .get(incarnation)
            .and_then(Weak::upgrade)
    }
    pub fn register(&self, runtime: &Arc<bcs_dist_worker::WorkerRuntime>) {
        self.0.lock().unwrap().insert(
            runtime.instance().incarnation.clone(),
            Arc::downgrade(runtime),
        );
    }
}

#[async_trait]
impl bcs_service_api::port::dist_runtime::DistWorkerPeerPort for Peers {
    async fn handoff(
        &self,
        target: &MemberRecord,
        request: HandoffRequest,
    ) -> Result<HandoffOutcome, bcs_service_api::types::dist_runtime::RuntimeError> {
        use bcs_service_api::application::dist_runtime::DistWorkerRuntimeService;
        let runtime = self
            .peer_of(&target.instance.incarnation)
            .ok_or_else(|| bcs_service_api::types::dist_runtime::RuntimeError {
                code: "peer_offline".into(),
            })?;
        let application = bcs_app_dist_runtime::WorkerRuntimeApplication::new(runtime);
        DistWorkerRuntimeService::accept_handoff(
            &application,
            request.from.owner.instance.clone(),
            request,
        )
        .await
    }
    async fn source_done(
        &self,
        target: &MemberRecord,
        source: Instance,
        claim: ShardClaim,
        id: RequestId,
    ) -> Result<bool, bcs_service_api::types::dist_runtime::RuntimeError> {
        use bcs_service_api::application::dist_runtime::DistWorkerRuntimeService;
        let runtime = self
            .peer_of(&target.instance.incarnation)
            .ok_or_else(|| bcs_service_api::types::dist_runtime::RuntimeError {
                code: "peer_offline".into(),
            })?;
        let application = bcs_app_dist_runtime::WorkerRuntimeApplication::new(runtime);
        DistWorkerRuntimeService::handoff_done(&application, source, claim, id).await
    }
}

/// The delayed-contract recorder (D3/D8): nothing in the current lane may
/// call it; the companion asserts the journal stays empty.
#[derive(Default)]
pub struct HeldCalls(Mutex<Vec<String>>);

impl HeldCalls {
    pub fn as_vec(&self) -> Vec<String> {
        self.0.lock().unwrap().clone()
    }
}

#[async_trait]
impl bcs_dist_connector::delayed::HeldCallRecovery for HeldCalls {
    async fn repost_held(
        &self,
        dead: &Instance,
        _: bcs_service_api::port::repo::distributed::common::PageRequest,
    ) -> Result<bcs_service_api::port::repo::distributed::common::Page<Did>, bcs_service_api::port::repo::distributed::common::StoreError> {
        self.0.lock().unwrap().push(format!("repost:{}", dead.incarnation));
        Err(bcs_service_api::port::repo::distributed::common::StoreError::NotApplied {
            code: "delayed_contract".into(),
        })
    }
    async fn release(
        &self,
        did: &Did,
        _: &Holder,
    ) -> Result<(), bcs_service_api::port::repo::distributed::common::StoreError> {
        self.0.lock().unwrap().push(format!("release:{}", did.0));
        Err(bcs_service_api::port::repo::distributed::common::StoreError::NotApplied {
            code: "delayed_contract".into(),
        })
    }
}

// ---------------------------------------------------------------------------
// The controllable downstream A2A journal (protocol-allowed fixture):
// every remote start executes exactly once per stable request — the
// idempotent dedupe replay answers the same remote ref without a second
// execution — and completion happens only when the test flips it.
// ---------------------------------------------------------------------------

pub struct DownstreamJournal {
    killed: AtomicBool,
    pub executions: AtomicUsize,
    pub starts_seen: AtomicUsize,
    pub dedupe_hits: AtomicUsize,
    started: Mutex<HashMap<RequestId, (RemoteTaskRef, String)>>,
    /// Node-keyed completions: `finish(node)` is the remote finishing that
    /// node's work; every later query of the node answers Final.
    pub completed: Mutex<HashMap<String, Value>>,
}

impl DownstreamJournal {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            killed: AtomicBool::new(false),
            executions: AtomicUsize::new(0),
            starts_seen: AtomicUsize::new(0),
            dedupe_hits: AtomicUsize::new(0),
            started: Mutex::new(HashMap::new()),
            completed: Mutex::new(HashMap::new()),
        })
    }
    /// The in-process connector-death gate: every agent-port call of the
    /// dead incarnation hangs forever — the process-gone face of the
    /// transport, so the predecessor's actor never answers anything again.
    pub fn kill(&self) {
        self.killed.store(true, Ordering::SeqCst);
    }
    /// Re-opens the transport for NEW calls (the successor incarnation):
    /// the dead incarnation's already-hung futures stay hung forever — a
    /// never-resolving poll is exactly the socket-gone face — so only
    /// calls made after the re-open can answer.
    pub fn reopen(&self) {
        self.killed.store(false, Ordering::SeqCst);
    }
    /// Completes the remote work of `node`: subsequent queries answer Final
    /// with the node's answer.
    pub fn finish(&self, node: &str) {
        // The A2A complete-result shape the connector's completed-result
        // rule accepts: an ordered artifact checklist (never a bare word).
        self.completed.lock().unwrap().insert(
            node.to_string(),
            json!({
                "state": "completed",
                "artifacts": [{
                    "artifactId": format!("{node}-answer"),
                    "parts": [{"text": format!("answer-of-{node}")}],
                }],
            }),
        );
    }
    fn started_of(&self, request: &RequestId) -> Option<(RemoteTaskRef, String)> {
        self.started.lock().unwrap().get(request).cloned()
    }
}

#[async_trait]
impl DistAgentClientPort for DownstreamJournal {
    async fn start(&self, _: &CallAuthority, request: StableSendRequest) -> SendOutcome {
        if self.killed.load(Ordering::SeqCst) {
            pending::<SendOutcome>().await;
        }
        self.starts_seen.fetch_add(1, Ordering::SeqCst);
        if let Some((remote, _node)) = self.started_of(&request.request_id) {
            // The persisted-dedupe replay of the same stable request: the
            // remote task already exists — no second execution.
            self.dedupe_hits.fetch_add(1, Ordering::SeqCst);
            return SendOutcome::Accepted { remote, events: None };
        }
        self.executions.fetch_add(1, Ordering::SeqCst);
        let remote = RemoteTaskRef {
            task_id: format!("remote-{}", request.request_id.0),
            context_id: None,
        };
        self.started
            .lock()
            .unwrap()
            .insert(request.request_id.clone(), (remote.clone(), request.node.0.clone()));
        SendOutcome::Accepted { remote, events: None }
    }
    async fn send_input(
        &self,
        _: &CallAuthority,
        _: &RemoteTaskRef,
        _: StableSendRequest,
    ) -> SendOutcome {
        if self.killed.load(Ordering::SeqCst) {
            pending::<SendOutcome>().await;
        }
        SendOutcome::OutcomeUnknown {
            code: "companion_no_input".into(),
        }
    }
    async fn query(&self, authority: &CallAuthority, query: RemoteQuery) -> QueryOutcome {
        if self.killed.load(Ordering::SeqCst) {
            pending::<QueryOutcome>().await;
        }
        let (remote, node) = match &query {
            RemoteQuery::ByTask(remote) => (remote.clone(), authority.node.0.clone()),
            RemoteQuery::ByRequest(request) => {
                let Some((remote, node)) = self.started_of(request) else {
                    return QueryOutcome::NotFound;
                };
                (remote, node)
            }
        };
        let answer = self.completed.lock().unwrap().get(&node).cloned();
        match answer {
            Some(answer) => QueryOutcome::Found {
                remote,
                status: TaskStatus::Completed,
                snapshot: Payload::Inline(answer),
            },
            None => QueryOutcome::Found {
                remote,
                status: TaskStatus::Working,
                snapshot: Payload::Inline(json!({"state": "working"})),
            },
        }
    }
    async fn subscribe(
        &self,
        _: &CallAuthority,
        _: &RemoteTaskRef,
        _: Option<ReplayToken>,
    ) -> Result<RemoteEventStream, AgentReadError> {
        Err(AgentReadError {
            code: "companion_subscribe_off".into(),
        })
    }
    async fn cancel(
        &self,
        _: &CallAuthority,
        _: &RemoteTaskRef,
        _: RequestId,
    ) -> CancelOutcome {
        if self.killed.load(Ordering::SeqCst) {
            pending::<CancelOutcome>().await;
        }
        CancelOutcome::OutcomeUnknown {
            code: "companion_cancel_unknown".into(),
        }
    }
}

// ---------------------------------------------------------------------------
// The assembled companion world.
// ---------------------------------------------------------------------------

/// One live Worker incarnation over the world's durable joints; crash
/// vectors stop a handle, takeover vectors add one.
pub struct WorkerHandle {
    pub runtime: Arc<bcs_dist_worker::WorkerRuntime>,
    pub processor: Arc<bcs_dist_worker::WorkerProcessor>,
    pub stopped: bool,
}

pub struct CompanionWorld {
    pub assembly: GroupA2aAssembly,
    pub model: Arc<Model>,
    pub journal: Arc<DownstreamJournal>,
    pub peers: Arc<Peers>,
    pub held_calls: Arc<HeldCalls>,
    pub workers: Mutex<Vec<WorkerHandle>>,
}

impl CompanionWorld {
    /// Full real assembly over the in-process Model store ports, a temp
    /// SQLite archive pair, the two-node catalog, the D0 policy, the
    /// downstream journal, the in-process peers and the delayed-contract
    /// recorder. The session document of the group is seeded through the
    /// provider's own document port — the durable write a publication
    /// service owns in a production world.
    pub async fn assemble(config: GroupA2aConfig) -> Arc<Self> {
        let model = Arc::new(Model::default());
        let journal = DownstreamJournal::new();
        let peers = Arc::new(Peers::default());
        let held_calls = Arc::new(HeldCalls::default());
        let provider = GroupA2aProvider {
            kv: model.clone(),
            documents: model.clone(),
            dispatch_documents: model.clone(),
            queue_json: model.clone(),
            zset: model.clone(),
            streams: model.clone(),
            leases: model.clone(),
        };
        let host = GroupA2aHost {
            directory: Arc::new(Catalog),
            policy: Arc::new(AllowPolicy),
            downstream: journal.clone(),
            held_call_recovery: held_calls.clone(),
            peers: peers.clone(),
        };
        let archive = tempfile::tempdir().expect("temp archive dir");
        let assembly = bcs::server::group_a2a_wiring::assemble_inprocess(
            &config,
            provider,
            host,
            archive.path().to_path_buf(),
        )
        .await
        .expect("same-process joint assembly must mount over the real roles");
        peers.register(&assembly.roles.runtime);
        let world = Arc::new(Self {
            assembly,
            model,
            journal,
            peers,
            held_calls,
            workers: Mutex::new(vec![]),
        });
        // The wired Worker pair is the first live incarnation of the drive.
        {
            let roles = &world.assembly.roles;
            world.workers.lock().unwrap().push(WorkerHandle {
                runtime: roles.runtime.clone(),
                processor: roles.processor.clone(),
                stopped: false,
            });
        }
        Arc::clone(&world).seed_session().await;
        world
    }

    /// The durable publication write of the group's strict session: the
    /// immutable SessionSpec document at `layout.spec(sid)`, participants
    /// and workflow of the frozen catalog definition.
    async fn seed_session(self: Arc<Self>) {
        let frozen = Catalog
            .resolve(&scope(), &group_id())
            .await
            .expect("catalog resolves the published group");
        let spec = SessionSpec {
            schema_version: 1,
            sid: sid(),
            shard: bcs_dist_store::layout::KeyLayout::shard_of(&sid()).expect("sid shard"),
            scope: scope(),
            kind: SessionKind::FsmGroup,
            group: group_id(),
            workflow: frozen.workflow,
            participants: frozen.participants,
            limits: frozen.limits,
            digest: Digest("companion-spec".into()),
            created_at: TimestampMillis(0),
        };
        let key = world_layout(&self).spec(&sid()).expect("spec key");
        self.model
            .create_document(&key, &serde_json::to_value(&spec).unwrap())
            .await
            .expect("seed session document");
    }

    /// A strict round request of the published group (the production entry
    /// the mounted `with_rounds` seam serves): stable request id, explicit
    /// generation, the seeded workflow ref and an empty history cut.
    pub fn round(&self, message: &str, generation: u64) -> GroupStartRequest {
        let empty_history = json!({"entries": []});
        AcceptedRound {
            input: RoundInput {
                schema_version: RoundSchemaVersion::V1,
                source: GroupRoundSource::GroupA2a,
                key: RoundKey {
                    scope: scope(),
                    group: group_id(),
                    sid: sid(),
                    tid: Tid(format!("{}.{}", sid().0, message)),
                    generation: generation.try_into().unwrap(),
                },
                ordered_parts: vec![RoundPart::Text {
                    text: message.into(),
                }],
                workflow_ref: workflow_ref(),
                history_cut: BlobRef {
                    key: "companion-history".into(),
                    digest: bcs_dist_encoding::digest_json(&empty_history),
                },
                // Absolute wall-clock deadline: the round must live inside a
                // real window (install freezes rounds whose window elapsed).
                execution_deadline: TimestampMillis(now_ms().0 + 240_000),
            },
            request_id: RequestId(format!("request-{message}")),
            request_digest: Digest(format!("digest-{message}")),
            normalization_ref: BlobRef {
                key: "companion-norm".into(),
                digest: Digest("companion-norm-digest".into()),
            },
            return_configuration: json!({"mode":"text"}),
        }
    }

    /// The live strict admit/get seam of the assembled surface.
    pub async fn admit_round(&self, request: &GroupStartRequest) -> Admission {
        self.assembly
            .roles
            .gateway_admission
            .admit_group_round(&scope(), request)
            .await
            .expect("licensed admit must answer")
    }

    /// The licensed authority view of one round key (`get` of the seam).
    pub async fn round_view(&self, key: &RoundKey) -> Option<GroupRoundView> {
        self.assembly
            .roles
            .rounds
            .get(key)
            .await
            .expect("licensed get must answer")
    }

    /// Drives n bounded host heartbeats of every live Worker incarnation
    /// (runtime tick + processor tick per handle), then the shared joint
    /// maintenance: inbox repair/discover, the supervisor pass (when
    /// enabled) and the bounded reclaim batch.
    pub async fn drive(&self, n: usize) {
        for _ in 0..n {
            // The in-process Model is the test-only lease provider: its
            // lease/membership expiries read the model's own clock, so the
            // host drive advances it exactly like the Singlebox worker story
            // does. Production reads real clocks on the (P) provider.
            self.model.advance(Duration::from_millis(10));
            for worker in self.workers.lock().unwrap().iter_mut() {
                if worker.stopped {
                    continue;
                }
                let _ = worker.runtime.heartbeat().await;
                let _ = worker.runtime.tick().await;
                let _ = worker.processor.tick().await;
            }
            use bcs_service_api::port::repo::distributed::admission::AdmissionMaintenancePort as _;
            for shard in &self.assembly.roles.shards {
                let _ = self.assembly.roles.inbox.repair(*shard).await;
                let _ = self.assembly.roles.inbox.discover(*shard).await;
            }
            if let Some(supervisor) = &self.assembly.roles.supervisor {
                let mut supervisor = supervisor.lock().await;
                let _ = supervisor.tick().await;
            }
            // The host supervision pass of the joint assembly: dead
            // Connector members get their held dispatches re-hinted
            // (delayed contract D3, host-owned).
            self.assembly.roles.repost_dead_connector_hints().await;
            tokio::time::sleep(Duration::from_millis(5)).await
        }
    }

    /// Starts the real connector run loop of the assembly (one
    /// incarnation), returning its task handle so the crash vectors can
    /// stop it.
    pub fn start_connector(&self) -> tokio::task::JoinHandle<()> {
        let engine = self.assembly.roles.connector.clone();
        tokio::spawn(async move {
            let _ = engine.run().await;
        })
    }

    /// Declares the assembly-mounted Connector incarnation halted (host
    /// statement of the in-process crash the cross-process matrices express
    /// through liveness) and starts its successor — the host supervision
    /// act the recovery pass rides on.
    pub async fn successor_after_connector_death(
        self: &Arc<Self>,
        name: &str,
    ) -> (tokio::task::JoinHandle<()>, bcs_dist_connector::ConnectorEngine) {
        let dead = {
            bcs_service_api::port::dist_runtime::DistRuntimeControlPort::snapshot(
                &self.assembly.roles.connector,
            )
            .await
            .expect("connector snapshot")
            .instance
        };
        if let Some(recovery) = &self.assembly.roles.held_recovery {
            recovery.retire_connector(dead);
        }
        self.connect_successor(name)
    }

    /// Starts a successor Connector incarnation on the same durable joints
    /// (queue, inbox, membership, archive) with the same downstream journal
    /// and delayed-contract recorder: the successor inherits everything
    /// except the dead incarnation's identity.
    pub fn connect_successor(
        self: &Arc<Self>,
        name: &str,
    ) -> (tokio::task::JoinHandle<()>, bcs_dist_connector::ConnectorEngine) {
        let roles = &self.assembly.roles;
        let mut config = bcs_dist_connector::config::ConnectorConfig::new(
            Instance {
                node: format!("{name}-connector"),
                incarnation: format!("{name}-connector-1"),
            },
            PoolId(POOL.into()),
        );
        config.pool = PoolId(POOL.into());
        // Membership registrations must be reachable to be accepted.
        config.control_address = format!("http://{name}-connector.example.invalid");
        let engine = bcs_dist_connector::ConnectorEngine::new(
            config,
            bcs_dist_connector::config::ConnectorPorts {
                queue: roles.queue.clone(),
                inbox: roles.inbox.clone(),
                agent: roles.downstream.clone(),
                membership: roles.coordination.clone(),
                blobs: roles.archive.clone(),
                recovery: self.held_calls.clone(),
                rules: Arc::new(bcs_dist_connector::rules::DistConnectorRules),
            },
        )
        .expect("successor connector engine");
        let handle = tokio::spawn({
            let engine = engine.clone();
            async move {
                let _ = engine.run().await;
            }
        });
        (handle, engine)
    }

    /// Registers a second real Worker incarnation (graceful handoff peer)
    /// on the same durable joints, with its own real processor over the
    /// same strict-round spine.
    pub async fn add_worker(&self, name: &str) {
        let roles = &self.assembly.roles;
        let runtime = bcs_dist_worker::WorkerRuntime::start(
            name.into(),
            format!("http://{name}.example.invalid"),
            worker_config(roles.shards.clone()),
            roles.coordination.clone(),
            roles.coordination.clone(),
            roles.coordination.clone(),
            roles.inbox.clone(),
            roles.inbox.clone(),
            self.peers.clone(),
            Arc::new(|_| Ok(empty_checkpoint())),
        )
        .await
        .expect("second worker runtime starts");
        self.peers.register(&runtime);
        let processor = Arc::new(
            bcs_dist_worker::WorkerProcessor::new(
                runtime.clone(),
                bcs_dist_worker::ProcessorPorts {
                    scan_budget: roles.scan_budget.clone(),
                    control: roles.coordination.clone(),
                    admission: Arc::new(bcs_dist_store::inbox::StoreAdmissionControl::new(
                        (*roles.inbox).clone(),
                        roles.feed.clone(),
                    )),
                    runner: Arc::new(bcs_dist_runner_fsm::FsmReducerRunner::d0()),
                    projection: Arc::new(bcs_dist_projection::OutputProjectionService),
                    directory: roles.directory.clone(),
                    tasks: roles.feed.clone(),
                    output: roles.feed.clone(),
                    blobs: roles.archive.clone(),
                    results: roles.archive.clone(),
                    dispatch: roles.dispatch.clone(),
                    rounds: Some(roles.rounds.clone()),
                    archives: Some(roles.artifacts.clone()),
                    now: Arc::new(now_ms),
                },
                bcs_dist_worker::ProcessorConfig::default(),
            )
            .expect("second processor assembles"),
        );
        self.workers.lock().unwrap().push(WorkerHandle {
            runtime,
            processor,
            stopped: false,
        });
    }
}

fn world_layout(world: &CompanionWorld) -> &bcs_dist_store::layout::KeyLayout {
    &world.assembly.roles.layout
}

fn worker_config(shards: Vec<ShardId>) -> bcs_dist_worker::WorkerConfig {
    bcs_dist_worker::WorkerConfig {
        shards,
        heartbeat_interval: Duration::from_millis(50),
        lease_ttl: Duration::from_secs(1),
        request_timeout: Duration::from_millis(200),
        exit_margin: Duration::from_millis(5),
        check_interval: Duration::from_millis(5),
        candidate_backoff: Duration::from_millis(5),
        max_active_sessions: 8,
        max_acquires_per_tick: 4,
        max_shards_per_tick: 1,
        page_size: 128,
        ..bcs_dist_worker::WorkerConfig::default()
    }
}

fn empty_checkpoint() -> bcs_service_api::port::repo::distributed::session::Checkpoint {
    bcs_service_api::port::repo::distributed::session::Checkpoint {
        format_version: 1,
        commit_seq: CommitSeq(0),
        consumed: None,
        tasks: Default::default(),
        runner_state: None,
        dispatch_seq: Default::default(),
        deadlines: vec![],
        deadline_history: Default::default(),
        view_drafts: Default::default(),
        last_event_id: None,
        feed_publications: Vec::new(),
        outbox: None,
    }
}


