//! Bounded T1 protocol prototype only. Never linked into a production binary.
//! Real CoordinationStore handles owner seals and checkpoint CAS. Model supplies
//! document/lease primitives, not durability. All IDs in this fixture share scope.
#![allow(dead_code, clippy::unwrap_used, clippy::expect_used, reason = "prototype fixture")]
mod lifecycle;
mod feed;
mod listing;
mod reservation;
use async_trait::async_trait;
use bcs_dist_model::*;
use bcs_dist_store::{coordination::CoordinationStore, layout::KeyLayout};
use bcs_service_api::port::repo::distributed::{common::*, ownership::*, session::*, group_round::*};
use bcs_store_api::{document::DocumentStorePlugin, Version, WriteOutcome};
use bcs_test_support::store_model::Model;
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};

pub struct Prototype {
    model: Arc<Model>,
    store: CoordinationStore,
    lease: MembershipLease,
    claim: ShardClaim,
    lose_commit: std::sync::atomic::AtomicBool,
}

fn error(code: &str) -> StoreError { StoreError::Invalid { code: code.into() } }
fn dependency(code: &str) -> StoreError { StoreError::NotApplied { code: code.into() } }
fn encode<T: serde::Serialize>(value: &T) -> Result<Value, StoreError> {
    serde_json::to_value(value).map_err(|_| error("encode"))
}
fn decode<T: serde::de::DeserializeOwned>(value: Value) -> Result<T, StoreError> {
    serde_json::from_value(value).map_err(|_| error("decode"))
}
/// Container identity for the prototype's multi-round record store. The real
/// port ties runner state to exactly one active task; this fixture keeps all
/// bounded round records in one state value instead.
fn records_tid() -> Tid { Tid("s0042.records".into()) }
fn initial() -> Checkpoint {
    Checkpoint { format_version: 1, commit_seq: CommitSeq(0), consumed: None,
        tasks: Default::default(), deadline_history: Default::default(),
        runner_state: Some(TaskRunnerState { tid: records_tid(), state: RunnerState
            { format_version: 1, value: json!({"records": [], "generation": 0}) } }),
        dispatch_seq: Default::default(), deadlines: vec![], view_drafts: Default::default(),
        last_event_id: None, outbox: None }
}
/// The record store lives in the checkpoint's runner state; absent state is an
/// error here, never an empty store, so a decode gap cannot look like consent.
fn runner(checkpoint: &Checkpoint) -> Result<&Value, StoreError> {
    checkpoint.runner_state.as_ref().map(|r| &r.state.value)
        .ok_or_else(|| error("runner_state_missing"))
}
fn expected_scope() -> TaskScope {
    TaskScope { tenant: TenantId("tenant".into()), principal: PrincipalId("caller".into()) }
}
pub fn request(session: &str, message: &str, generation: u64) -> GroupStartRequest {
    AcceptedRound {
        input: RoundInput { schema_version: RoundSchemaVersion::V1,
            source: GroupRoundSource::GroupA2a,
            key: RoundKey { scope: expected_scope(), group: GroupId("group".into()),
                sid: Sid(format!("s0042.{session}")), tid: Tid(format!("s0042.{session}.{message}")),
                generation: generation.try_into().unwrap() },
            ordered_parts: vec![RoundPart::Text { text: message.into() }],
            workflow_ref: WorkflowRef { definition_id: "flow".into(), revision: "1".into(), digest: Digest("wf".into()) },
            history_cut: BlobRef { key: "empty-history".into(), digest: Digest("empty".into()) },
            execution_deadline: TimestampMillis(100_000) },
        request_id: RequestId(message.into()), request_digest: Digest(format!("digest-{message}")),
        normalization_ref: BlobRef { key: "norm-v1".into(), digest: Digest("norm-digest".into()) },
        return_configuration: json!({"mode":"text"}),
    }
}

impl Prototype {
    pub async fn new() -> Self { Self::from_model(Arc::new(Model::default()), 1).await }
    async fn from_model(model: Arc<Model>, epoch: u64) -> Self {
        let store = CoordinationStore::new(model.clone(), model.clone(), model.clone(),
            KeyLayout::new("t1", "positive").unwrap()).unwrap();
        let me = Instance { node: "worker".into(), incarnation: epoch.to_string() };
        let lease = store.register(me.clone(), RuntimeRole::Worker, "http://worker.example.test".into(),
            Duration::from_secs(600)).await.unwrap();
        let claim = match store.claim(ClaimShard { shard: ShardId(42), me,
            expected_epoch: if epoch == 1 { None } else { Some(WorkerEpoch(epoch-1)) },
            request_id: RequestId(format!("claim-{epoch}")) }).await.unwrap() {
            LeaseClaim::Claimed(c) | LeaseClaim::AlreadyClaimed(c) => c,
            other => panic!("{other:?}"),
        };
        Self { model, store, lease, claim, lose_commit: std::sync::atomic::AtomicBool::new(false) }
    }
    pub async fn takeover(&self) -> Self {
        self.store.retire(&self.lease).await.unwrap();
        Self::from_model(self.model.clone(), self.claim.owner.epoch.0 + 1).await
    }
    pub async fn initialize_checkpoint(&self, sid: &Sid) -> Result<(), StoreError> {
        self.acquired(sid).await.map(|_| ())
    }
    pub fn lose_next_commit_reply(&self) {
        self.lose_commit.store(true, std::sync::atomic::Ordering::SeqCst);
    }
    async fn document(&self, key: &str) -> Result<Option<(Version, Value)>, StoreError> {
        self.model.read_document(key).await.map(|v| v.map(|v| (v.version, v.value)))
            .map_err(|_| dependency("document_read"))
    }
    async fn replace(&self, key: &str, old: Option<Version>, value: Value) -> Result<bool, StoreError> {
        let outcome = match old {
            Some(v) => self.model.replace_document(key, v, &value).await,
            None => self.model.create_document(key, &value).await,
        }.map_err(|_| StoreError::OutcomeUnknown { operation_id: key.into() })?;
        Ok(matches!(outcome, WriteOutcome::Applied { .. }))
    }
    fn validate(&self, key: &RoundKey) -> Result<(), StoreError> {
        if key.scope != expected_scope() || key.group.0 != "group" { return Err(error("scope")); }
        if KeyLayout::shard_of(&key.sid)? != ShardId(42) { return Err(error("shard")); }
        Ok(())
    }
    async fn acquired(&self, sid: &Sid) -> Result<AcquiredSession, StoreError> {
        match self.store.acquire(sid, &self.claim, initial()).await? {
            AcquireOutcome::Acquired(a) => Ok(a),
            _ => Err(dependency("fenced")),
        }
    }
    async fn commit(&self, a: AcquiredSession, state: Value, operation: &str) -> Result<(), StoreError> {
        let mut next = a.envelope.checkpoint;
        let expected = next.commit_seq;
        next.commit_seq = CommitSeq(expected.0.checked_add(1).ok_or_else(|| error("overflow"))?);
        next.runner_state.as_mut().map(|r| r.state.value = state)
            .ok_or_else(|| error("runner_state_missing"))?;
        let id = CommitId(format!("{operation}-{}", next.commit_seq.0));
        let digest = Digest(serde_json::to_string(&next.runner_state).map_err(|_| error("encode"))?);
        next.outbox = Some(CommittedBatch { created_at: None, commit_id: id.clone(),
            source_commit: next.commit_seq, content_digest: digest.clone(), effects: vec![] });
        if self.lose_commit.swap(false, std::sync::atomic::Ordering::SeqCst) {
            self.model.lose_next_response();
        }
        match self.store.commit(CommitRequest { purpose: CommitPurpose::Ordinary { control_revision: 0 },
            owner: a.ownership, expected_commit_seq: expected,
            commit_id: id, content_digest: digest, candidate: next }).await? {
            CommitOutcome::Committed(_) | CommitOutcome::AlreadyCommitted(_) => Ok(()),
            _ => Err(dependency("commit_conflict")),
        }
    }
    /// Registry is written before any checkpoint mutation, in this isolated scope.
    /// It is finite and never pruned by this prototype; saturation fails closed.
    pub async fn prepare(&self, request: &GroupStartRequest) -> Result<(), StoreError> {
        self.validate(&request.input.key)?;
        for _ in 0..8 {
            let old = self.document("t1-group-registry").await?;
            let (version, mut rows) = match old { Some((v,x)) => (Some(v), x), None => (None, json!([])) };
            let rows_array = rows.as_array_mut().ok_or_else(|| error("registry"))?;
            let sid = &request.input.key.sid.0;
            if rows_array.iter().any(|v| v.as_str() == Some(sid)) { return Ok(()); }
            if rows_array.len() >= 16 { return Err(dependency("registry_capacity")); }
            rows_array.push(json!(sid));
            if self.replace("t1-group-registry", version, rows).await? { return Ok(()); }
        }
        Err(dependency("registry_contention"))
    }
    async fn find_request(&self, request: &GroupStartRequest) -> Result<Option<AcceptedRound>, StoreError> {
        self.validate(&request.input.key)?;
        let Some((_, registry)) = self.document("t1-group-registry").await? else { return Ok(None) };
        for sid in registry.as_array().ok_or_else(|| error("registry"))? {
            let sid = Sid(sid.as_str().ok_or_else(|| error("sid"))?.into());
            if let Some(e) = self.store.load(&sid).await? {
                for record in records(runner(&e.checkpoint)?)? {
                    let accepted: AcceptedRound = decode(record["accepted"].clone())?;
                    if accepted.request_id == request.request_id { return Ok(Some(accepted)); }
                }
            }
        }
        Ok(None)
    }
    pub async fn submit(&self, request: &GroupStartRequest, authorized: bool, current_supported: bool)
        -> Result<Admission, StoreError>
    {
        if !authorized { return Err(error("unauthorized")); }
        let identity=GroupRequestIdentity::strict(&request.input.key.scope,&request.input.key.group,&request.request_id);
        match self.lookup(&identity).await? {
            GroupRequestRecord::Accepted(_) | GroupRequestRecord::Prepared(_) => return self.admit(request).await,
            GroupRequestRecord::Expired => return Ok(Admission::Expired),
            GroupRequestRecord::Absent => (),
        }
        if !current_supported { return Err(error("capability")); }
        self.admit(request).await
    }
}
fn records(state: &Value) -> Result<&Vec<Value>, StoreError> {
    state["records"].as_array().ok_or_else(|| error("records"))
}
fn records_mut(state: &mut Value) -> Result<&mut Vec<Value>, StoreError> {
    state["records"].as_array_mut().ok_or_else(|| error("records"))
}
fn matching<'a>(state: &'a mut Value, key: &RoundKey) -> Result<&'a mut Value, StoreError> {
    let encoded = encode(key)?;
    records_mut(state)?.iter_mut().find(|r| r["accepted"]["input"]["key"] == encoded)
        .ok_or_else(|| error("round_missing"))
}
#[async_trait]
impl GroupRoundRepo for Prototype {
    async fn lookup(&self, identity: &GroupRequestIdentity<'_>) -> Result<GroupRequestRecord, StoreError> {
        let parts=identity.components();
        if parts[1]!="tenant" || parts[2]!="caller" || parts[3]!="group" { return Err(error("scope")); }
        let Some((_,intent))=self.document(&format!("request:{}",parts[4])).await? else { return Ok(GroupRequestRecord::Absent) };
        if intent["state"]=="abandoned" { return Ok(GroupRequestRecord::Absent); }
        let request:AcceptedRound=decode(intent["request"].clone())?;
        if let Some(accepted)=self.find_request(&request).await? { return Ok(GroupRequestRecord::Accepted(accepted)); }
        Ok(GroupRequestRecord::Prepared(request))
    }
    async fn admit(&self, request: &GroupStartRequest) -> Result<Admission, StoreError> {
        self.validate(&request.input.key)?;
        if let Some(original) = self.find_request(request).await? {
            return Ok(if original.request_digest == request.request_digest
                && original.input.key.sid == request.input.key.sid {
                Admission::Replay { accepted: original }
            } else { Admission::Conflict });
        }
        // Force the real read/CAS interleaving that an in-memory ready future
        // otherwise hides. This is a scheduler yield, not a synchronization lock.
        tokio::task::yield_now().await;
        self.prepare(request).await?;
        let a = self.acquired(&request.input.key.sid).await?;
        let state = runner(&a.envelope.checkpoint)?.clone();
        // A winner may have committed after the initial scope-wide lookup.
        for record in records(&state)? {
            let original: AcceptedRound = decode(record["accepted"].clone())?;
            if original.request_id == request.request_id {
                return Ok(if original.request_digest == request.request_digest {
                    Admission::Replay { accepted: original }
                } else { Admission::Conflict });
            }
        }
        if records(&state)?.iter().any(|r| r["terminal"].is_null()) { return Ok(Admission::Busy); }
        if state["generation"].as_u64().and_then(|v| v.checked_add(1)) != Some(request.input.key.generation.get()) {
            return Err(error("stale_generation"));
        }
        if records(&state)?.len() >= 16 { return Err(dependency("round_capacity")); }
        // Reserve and commit against one exact checkpoint head. Conflict
        // classification reads authority again; a pending intent is not Busy.
        let reserved = match self.reserve_only(request).await {
            Ok(reserved) => reserved,
            Err(e) => {
                if let Some(original) = self.find_request(request).await? {
                    return Ok(self.replay(request, original));
                }
                return Err(e);
            }
        };
        self.commit_reserved(&reserved).await
    }
    async fn get(&self, key: &RoundKey) -> Result<Option<GroupRoundView>, StoreError> {
        if self.validate(key).is_err() { return Ok(None); }
        let Some(e) = self.store.load(&key.sid).await? else { return Ok(None) };
        let key_value = encode(key)?;
        let Some(r) = records(runner(&e.checkpoint)?)?.iter()
            .find(|r| r["accepted"]["input"]["key"] == key_value) else { return Ok(None) };
        let terminal: Option<TerminalProof> = decode(r["terminal"].clone())?;
        let result = if let Some(t) = &terminal {
            let (_, value) = self.document(&t.result_ref.key).await?.ok_or_else(|| dependency("archive_missing"))?;
            if value["key"] != key_value || lifecycle::digest(&value["result"])? != t.result_ref.digest {
                return Err(error("archive_mismatch"));
            }
            let (_,closure)=self.document(&t.closure_ref.key).await?.ok_or_else(||dependency("closure_missing"))?;
            if closure["key"] != key_value || lifecycle::digest(&closure)? != t.closure_ref.digest {
                return Err(error("closure_mismatch"));
            }
            Some(Payload::Inline(value["result"].clone()))
        } else { None };
        Ok(Some(GroupRoundView { accepted: decode(r["accepted"].clone())?, terminal, result }))
    }
}
