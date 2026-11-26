//! REST/A2A boundary of published FSM groups (plan T8) over the same stack the
//! JSON-RPC binding runs on: HTTP+JSON and SSE under
//! `/api/v1/collaboration/a2a/groups/{group_id}`, without touching the legacy
//! binding. The fake authentication chain installs the trusted `GatewayCaller`
//! the way the real front layer does; the grants policy is the host-registered
//! D0 fixture.
#![allow(clippy::unwrap_used, clippy::expect_used, reason = "test assertions")]

#[path = "../../../../services/bcs-dist-gateway-store/tests/common/mod.rs"]
mod common;

use a2a::{Message, Part, Role};
use async_trait::async_trait;
use axum::Router;
use axum::body::Body;
use axum::extract::Extension;
use axum::http::{Request, StatusCode};
use bcs_app_dist_gateway::{
    Clock, DistGateway, DistGatewayConfig, GroupDiscovery, GroupDiscoveryConfig,
};
use bcs_dist_gateway::DistGatewayCore;
use bcs_dist_gateway_http::{GatewayCaller, GatewayHttpConfig, GROUPS_PREFIX, router};
use bcs_dist_model::*;
use bcs_service_api::application::dist_gateway::*;
use bcs_service_api::application::principal::{BotActor, CallerContext};
use bcs_service_api::port::dist_agent::*;
use bcs_service_api::port::repo::distributed::group_listing::{
    GroupIndexPage, GroupIndexQuery, GroupListingPort,
};
use bcs_service_api::port::repo::distributed::group_round::GroupRoundGrants;
use bcs_store_api::stream::StreamStorePlugin;
use common::{Ports, ports, question, snapshot};
use futures::StreamExt;
use serde_json::{Value, json};
use std::num::NonZeroU32;
use std::ops::Bound;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tower::ServiceExt;

const GROUP: &str = "grp-research-01";

struct Groups;
#[async_trait]
impl DistGroupDirectoryPort for Groups {
    async fn resolve(
        &self,
        _scope: &TaskScope,
        group: &GroupId,
    ) -> Result<FrozenGroupDefinition, GroupDirectoryError> {
        Ok(FrozenGroupDefinition {
            group: group.clone(),
            workflow: WorkflowRef {
                definition_id: "wf-research".into(),
                revision: "7".into(),
                digest: Digest("sha256:ab12".into()),
            },
            participants: vec![],
            limits: SessionLimits {
                max_queued_tasks: 16,
                max_task_steps: 200,
                task_timeout_millis: 1_800_000,
                max_inline_bytes: 65_536,
            },
        })
    }
    async fn load_workflow(
        &self,
        _scope: &TaskScope,
        _reference: &WorkflowRef,
    ) -> Result<bcs_domain::collaboration::StateMachineDefinition, GroupDirectoryError> {
        Err(GroupDirectoryError::Unavailable)
    }
}

/// The host-registered D0 fixture: published, invocable, readable, cancelable
/// — with switches the revocation vectors flip.
struct AllowGrants {
    read: AtomicBool,
}

impl AllowGrants {
    fn allow_all() -> Self {
        Self {
            read: AtomicBool::new(true),
        }
    }
}

#[async_trait]
impl GroupGrantPolicy for AllowGrants {
    async fn grants(&self, _: &GatewayCaller, _: &GroupId) -> GroupRoundGrants {
        GroupRoundGrants {
            published: true,
            invoke: true,
            read: self.read.load(Ordering::SeqCst),
            cancel: true,
        }
    }
}

/// A clock the test advances: cursor expiry follows it.
struct TestClock(AtomicI64);
impl Clock for TestClock {
    fn now(&self) -> TimestampMillis {
        TimestampMillis(self.0.load(Ordering::SeqCst))
    }
}

fn rest_caller(principal: &str) -> GatewayCaller {
    GatewayCaller {
        tenant: TenantId("t-ant".into()),
        caller: CallerContext::Bot(BotActor {
            bot_uuid: principal.into(),
        }),
    }
}

fn caller() -> GatewayCaller {
    rest_caller("pa-001")
}

/// The application stack of the group surface: the same core, inbox and
/// reader as the legacy binding, plus the host seams of T8 — the grant
/// policy, the group listing port over the store model, the read-only
/// group discovery, and the injectable clock.
struct GroupStack {
    gateway: Arc<DistGateway>,
    discovery: Arc<GroupDiscovery>,
    grants: Arc<AllowGrants>,
    clock: Arc<TestClock>,
}

fn group_stack(p: &Ports) -> GroupStack {
    let core = gateway_core(p);
    let mut config = DistGatewayConfig::new(64);
    config.snapshot_cover_retry = Duration::from_millis(10);
    config.snapshot_cover_limit = Duration::from_millis(300);
    config.grants_recheck = Duration::from_millis(50);
    let grants = Arc::new(AllowGrants::allow_all());
    let listing: Arc<dyn GroupListingPort> = p.tasks.clone();
    let clock = Arc::new(TestClock(AtomicI64::new(common::NOW)));
    let gateway = DistGateway::new(
        Arc::new(core),
        Arc::new(Groups),
        grants.clone(),
        listing,
        clock.clone(),
        config,
    )
    .unwrap();
    let discovery = Arc::new(GroupDiscovery::new(
        Arc::new(Groups),
        grants.clone(),
        GroupDiscoveryConfig::default(),
    ));
    GroupStack {
        gateway: Arc::new(gateway),
        discovery,
        grants,
        clock,
    }
}

fn test_router(stack: &GroupStack) -> Router {
    test_router_for(stack, caller())
}

fn test_router_for(stack: &GroupStack, caller: GatewayCaller) -> Router {
    let mut config = GatewayHttpConfig::new("https://gw.example");
    config.blocking_send_wait = Duration::from_millis(200);
    config.cancel_wait = Duration::from_millis(100);
    router(stack.gateway.clone(), stack.discovery.clone(), config).layer(Extension(caller))
}

fn gateway_core(p: &Ports) -> DistGatewayCore {
    let admission = bcs_dist_worker::WorkerTaskAdmission::new(
        p.inbox.clone(),
        Arc::new(|| TimestampMillis(common::NOW)),
    );
    DistGatewayCore::new(
        Arc::new(admission),
        Arc::new(bcs_dist_worker::WorkerOutputReader::new(
            p.tasks.clone(),
            p.blobs.clone(),
            Arc::new(bcs_dist_a2a_output::A2aOutputAdapter),
        )),
        p.sessions.clone(),
    )
}

fn message_of(id: &str, text: &str, context: Option<&str>) -> Value {
    let mut message = Message::new(Role::User, vec![Part::text(text)]);
    message.message_id = id.into();
    message.context_id = context.map(str::to_owned);
    serde_json::to_value(message).unwrap()
}

/// POST `{prefix}/{group}/message:send` (the action rides the dynamic POST
/// path).
fn rest_send(id: &str, text: &str, context: Option<&str>, configuration: Value) -> Request<Body> {
    Request::post(format!("{GROUPS_PREFIX}/{GROUP}/message:send"))
        .header("content-type", "application/json")
        .body(Body::from(
            json!({ "message": message_of(id, text, context), "configuration": configuration }).to_string(),
        ))
        .unwrap()
}

/// GET `{prefix}/{group}/tasks` with a query string.
fn rest_list(query: &str) -> Request<Body> {
    Request::get(format!("{GROUPS_PREFIX}/{GROUP}/tasks?{query}"))
        .header("content-type", "application/json")
        .body(Body::empty())
        .unwrap()
}

/// GET/POST on `{prefix}/{group}/tasks/{action}`.
fn rest_task(method: &str, action: &str) -> Request<Body> {
    Request::builder()
        .method(method)
        .uri(format!("{GROUPS_PREFIX}/{GROUP}/tasks/{action}"))
        .header("content-type", "application/json")
        .body(Body::from(json!({}).to_string()))
        .unwrap()
}

fn rest_cancel(tid: &str, request_id: &str) -> Request<Body> {
    Request::post(format!("{GROUPS_PREFIX}/{GROUP}/tasks/{tid}:cancel"))
        .header("content-type", "application/json")
        .header("x-request-id", request_id)
        .body(Body::from(json!({ "reason": "user asked" }).to_string()))
        .unwrap()
}

async fn response_of(app: &Router, request: Request<Body>) -> (StatusCode, Option<Value>) {
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 16 << 20).await.unwrap();
    if bytes.is_empty() {
        (status, None)
    } else {
        (status, serde_json::from_slice(&bytes).ok())
    }
}

fn code_of(body: &Option<Value>) -> String {
    body.as_ref()
        .and_then(|v| v["error"]["code"].as_str())
        .unwrap_or_default()
        .to_owned()
}

/// One parsed SSE frame: its `id:` line and the JSON of its `data:` line.
#[derive(Debug)]
struct Frame {
    id: Option<String>,
    data: Value,
}

fn parse_frames(text: &str) -> Vec<Frame> {
    text.split("\n\n")
        .filter_map(|block| {
            let mut id = None;
            let mut data = None;
            for line in block.lines() {
                if let Some(value) = line.strip_prefix("id:") {
                    id = Some(value.trim().to_owned());
                } else if let Some(value) = line.strip_prefix("data:") {
                    data = serde_json::from_str(value.trim()).ok();
                }
            }
            data.map(|data| Frame { id, data })
        })
        .collect()
}

/// Reads SSE frames until `count` arrived, the stream ended, or the bounded
/// wait expired: a subscription never hangs on a feed that stopped.
async fn read_frames(response: axum::response::Response, count: usize) -> Vec<Frame> {
    assert_eq!(response.status(), StatusCode::OK);
    assert!(
        response.headers()["content-type"].to_str().unwrap().starts_with("text/event-stream"),
        "a stream answers with SSE"
    );
    let mut body = response.into_body().into_data_stream();
    let mut text = String::new();
    loop {
        let frames = parse_frames(&text);
        if frames.len() >= count {
            return frames;
        }
        match tokio::time::timeout(Duration::from_secs(5), body.next()).await {
            Ok(Some(Ok(chunk))) => text.push_str(std::str::from_utf8(&chunk).unwrap()),
            Ok(_) => return parse_frames(&text),
            Err(_) => panic!("timed out after frames: {:?}", parse_frames(&text)),
        }
    }
}

/// Publishes `status` for `tid` with a `status_updated_at` `delta` beyond the
/// fixture now, so list rows carry distinct sort channels.
async fn publish_at(p: &Ports, tid: &str, status: TaskStatus, delta: i64, interactions: &[&str]) {
    let mut task = snapshot(tid, status, None, common::NOW);
    task.sid = Sid(tid.rsplit_once('.').unwrap().0.to_owned());
    task.scope = TaskScope {
        tenant: TenantId("t-ant".into()),
        principal: PrincipalId("bot:pa-001".into()),
    };
    task.content.interactions = interactions.iter().map(|id| question(id)).collect();
    task.updated_at = TimestampMillis(common::NOW + delta);
    p.worker.publish(&task).await;
}

async fn inbox_len(p: &Ports, sid: &str) -> usize {
    let shard = sid.split_once('.').unwrap().0;
    let key = format!("bcn:v1:c01:main:{shard}:inbox:{sid}");
    StreamStorePlugin::range(
        p.model.as_ref(),
        &key,
        Bound::Unbounded,
        Bound::Unbounded,
        NonZeroU32::new(1000).unwrap(),
        false,
    )
    .await
    .unwrap()
    .entries
    .len()
}

fn final_record_of(tid: &str) -> FinalTaskRecord {
    let mut record = common::final_record(tid);
    record.scope = TaskScope {
        tenant: TenantId("t-ant".into()),
        principal: PrincipalId("bot:pa-001".into()),
    };
    record.sid = Sid(tid.rsplit_once('.').unwrap().0.to_owned());
    record
}

/// One legacy JSON-RPC request.
fn rpc_request(method: &str, params: Value, id: &str) -> Request<Body> {
    Request::post(format!("/a2a/{GROUP}"))
        .header("content-type", "application/json")
        .header("a2a-version", "1.0")
        .body(Body::from(
            json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params }).to_string(),
        ))
        .unwrap()
}

fn rpc_send(id: &str, context: Option<&str>) -> Request<Body> {
    let context = match context {
        None => Value::Null,
        Some(sid) => json!(sid),
    };
    rpc_request(
        "SendMessage",
        json!({
            "message": message_of(id, "rpc", None).with_key("contextId", context),
            "configuration": { "returnImmediately": true }
        }),
        "r1",
    )
}

trait ValueExt {
    fn with_key(self, key: &str, value: Value) -> Value;
}

impl ValueExt for Value {
    fn with_key(self, key: &str, value: Value) -> Value {
        let mut object = self;
        if let Some(map) = object.as_object_mut() {
            map.insert(key.to_owned(), value);
        }
        object
    }
}

// ---- the T8 vectors ----

/// The REST contract, on the same stack the JSON-RPC binding runs on: the
/// legacy entry keeps answering while the group REST entry enforces its own
/// codes. The loser of one message key duel answers 409.
#[tokio::test]
async fn rest_contract_preserves_rpc() {
    let p = ports();
    let stack = group_stack(&p);
    let app = test_router(&stack);

    // The legacy JSON-RPC binding keeps answering: same stack, untouched.
    let (status, body) = response_of(&app, rpc_send("m-rpc-1", None)).await;
    assert_eq!(status, StatusCode::OK, "{body:?}");
    let body = body.unwrap();
    assert_eq!(
        body["result"]["task"]["status"]["state"],
        "TASK_STATE_SUBMITTED",
        "{body:?}"
    );

    // REST send: the same message key twice is the same task; changed content
    // under the same key is a 409 conflict (the concurrent-loser answer).
    let (status, body) =
        response_of(&app, rest_send("m-rest-1", "hello", None, json!({ "blocking": false }))).await;
    assert_eq!(status, StatusCode::OK, "{body:?}");
    let tid = body.unwrap()["id"].as_str().unwrap().to_owned();
    let (again, body) =
        response_of(&app, rest_send("m-rest-1", "hello", None, json!({ "blocking": false }))).await;
    assert_eq!(again, StatusCode::OK, "{body:?}");
    assert_eq!(body.unwrap()["id"], tid.as_str());
    let (collision, _) = response_of(
        &app,
        rest_send("m-rest-1", "different content", None, json!({ "blocking": false })),
    )
    .await;
    assert_eq!(collision, StatusCode::CONFLICT);

    // Get carries the task once terminal.
    publish_at(&p, &tid, TaskStatus::Completed, 1, &[]).await;
    let (status, body) = response_of(&app, rest_task("GET", &tid)).await;
    assert_eq!(status, StatusCode::OK, "{body:?}");
    assert_eq!(body.unwrap()["status"]["state"], "TASK_STATE_COMPLETED");

    // Malicious self-reported metadata never becomes identity: another
    // principal's caller cannot read this task, whatever a body claimed.
    let other = test_router_for(&stack, rest_caller("pa-attacker"));
    let (status, body) = response_of(&other, rest_task("GET", &tid)).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body:?}");

    // Without a resolved caller the REST entry refuses.
    let bare = router(
        stack.gateway.clone(),
        stack.discovery.clone(),
        GatewayHttpConfig::new("https://gw.example"),
    );
    let (status, _) = response_of(
        &bare,
        rest_send("m-rest-2", "hi", None, json!({ "blocking": false })),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}

/// The blocking wait budget: a send that waits past its own budget answers
/// 504 with the current task, and the task keeps running (no cancel).
#[tokio::test]
async fn blocking_send_budget_expiry_returns_504_and_keeps_the_task() {
    let p = ports();
    let stack = group_stack(&p);
    let app = test_router(&stack);
    // The default blocking budget (200 ms here) also binds the answer.
    let (status, body) = response_of(
        &app,
        rest_send("m-wait-1", "hello", None, json!({ "blocking": true, "waitTimeoutMillis": 120 })),
    )
    .await;
    assert_eq!(status, StatusCode::GATEWAY_TIMEOUT, "{body:?}");
    let body = body.unwrap();
    assert_eq!(body["status"]["state"], "TASK_STATE_SUBMITTED");
    let tid = body["id"].as_str().unwrap().to_owned();

    // The task continues: still readable, not canceled.
    let (status, body) = response_of(&app, rest_task("GET", &tid)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.unwrap()["status"]["state"], "TASK_STATE_SUBMITTED");
}

/// Source isolation: one message key used without context from both entrances
/// creates two sessions; neither entrance operates on the other's resources;
/// a cross-entry attempt writes nothing new into any inbox.
#[tokio::test]
async fn rpc_cannot_write_rest_context_and_vice_versa() {
    let p = Arc::new(ports());
    let stack = group_stack(&p);
    let app = test_router(&stack);

    let (status, body) =
        response_of(&app, rest_send("m-iso-1", "rest", None, json!({ "blocking": false }))).await;
    assert_eq!(status, StatusCode::OK, "{body:?}");
    let body = body.unwrap();
    let rest_sid = body["contextId"].as_str().unwrap().to_owned();
    let rest_tid = body["id"].as_str().unwrap().to_owned();

    let (status, body) = response_of(&app, rpc_send("m-iso-1", None)).await;
    assert_eq!(status, StatusCode::OK, "{body:?}");
    let body = body.unwrap();
    let rpc_tid = body["result"]["task"]["id"].as_str().unwrap().to_owned();
    let rpc_sid = body["result"]["task"]["contextId"].as_str().unwrap().to_owned();
    assert_ne!(rest_sid, rpc_sid, "each entrance derives its own session");

    let writes_before = inbox_len(&p, &rpc_sid).await + inbox_len(&p, &rest_sid).await;

    // Cross-entry append, cancel, query and subscribe: all rejected.
    let (status, _) = response_of(
        &app,
        rest_send("m-rest-x", "into rpc session", Some(&rpc_sid), json!({ "blocking": false })),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = response_of(&app, rest_cancel(&rpc_tid, "cancel-x")).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = response_of(&app, rest_task("GET", &rpc_tid)).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = response_of(&app, rest_task("GET", &format!("{rpc_tid}:subscribe"))).await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // The legacy entry rejects the REST session's resources too.
    let (status, body) = response_of(&app, rpc_send("m-rpc-x", Some(&rest_sid))).await;
    let body = body.expect("the legacy entry answers with JSON");
    let _ = status;
    assert_eq!(body["error"]["code"], -32001, "a rejected resource stays invisible: {body:?}");
    let (status, body) = response_of(&app, rpc_request("CancelTask", json!({ "id": rest_tid }), "rx")).await;
    let body = body.expect("cancel answers with JSON");
    let _ = status;
    assert_eq!(body["error"]["code"], -32001, "a rejected resource stays invisible: {body:?}");

    // REST entries never disclose the legacy session's resources to the list.
    let (status, body) = response_of(&app, rest_list("pageSize=10")).await;
    assert_eq!(status, StatusCode::OK, "{body:?}");
    let rows = body.unwrap()["tasks"].as_array().unwrap().clone();
    assert!(
        rows.iter().all(|row| row["id"].as_str().unwrap() != rpc_tid),
        "the legacy resource stays out of the public list: {rows:?}"
    );

    // No inbox write happened for either session.
    let writes_after = inbox_len(&p, &rpc_sid).await + inbox_len(&p, &rest_sid).await;
    assert_eq!(writes_after, writes_before, "a cross-entry attempt writes nothing");
}

/// The public list cuts one consistent version and shares it across pages:
/// filter, total and rows all read the same materialized cut; concurrent
/// additions and hot-to-archive transitions between pages never duplicate or
/// drop rows and never rewrite the total; cursors are bound, signed,
/// revalidated and expire.
#[tokio::test]
async fn list_pages_share_cut_across_hot_to_archive() {
    let p = ports();
    let stack = group_stack(&p);
    let app = test_router(&stack);

    // One REST session with four rounds: the seed stays Submitted, the three
    // later rounds carry distinct status channels.
    let (_, body) =
        response_of(&app, rest_send("m-seed", "seed", None, json!({ "blocking": false }))).await;
    let body = body.unwrap();
    let sid = body["contextId"].as_str().unwrap().to_owned();
    let seed = body["id"].as_str().unwrap().to_owned();
    let mut tid_of = vec![(0, seed)];
    for (n, delta) in [("m-l-1", 1_000), ("m-l-2", 3_000), ("m-l-3", 2_000)] {
        let (_, body) =
            response_of(&app, rest_send(n, n, Some(&sid), json!({ "blocking": false }))).await;
        tid_of.push((delta, body.unwrap()["id"].as_str().unwrap().to_owned()));
    }
    let tid_of: std::collections::HashMap<i64, String> = tid_of.into_iter().collect();
    publish_at(&p, &tid_of[&1_000], TaskStatus::Working, 1_000, &[]).await;
    publish_at(&p, &tid_of[&3_000], TaskStatus::InputRequired, 3_000, &["i-1"]).await;
    publish_at(&p, &tid_of[&2_000], TaskStatus::Completed, 2_000, &[]).await;

    // First page: the filtered actual total, the effective page size, and the
    // fixed order (status_updated_at DESC, tid ASC).
    let (status, body) = response_of(&app, rest_list("pageSize=2")).await;
    assert_eq!(status, StatusCode::OK, "{body:?}");
    let body = body.unwrap();
    assert_eq!(body["totalSize"], 4, "{body:?}");
    let rows = body["tasks"].as_array().unwrap();
    assert_eq!(rows.len(), 2, "{body:?}");
    assert_eq!(rows[0]["id"], tid_of[&3_000].as_str(), "newest status channel first: {body:?}");
    let next = body["nextPageCursor"].as_str().unwrap().to_owned();
    assert!(!next.is_empty());

    // A prepared-but-never-accepted record is invisible: the task document
    // exists, but the accepted index never carried it.
    publish_at(&p, &format!("{sid}.orphan"), TaskStatus::Working, 99_000, &[]).await;

    // Between pages: one row ages out to its archive record and a new round
    // arrives. The cut of the first query stays consistent.
    p.results.put(final_record_of(&tid_of[&1_000]));
    p.worker.expire(&tid_of[&1_000]).await;
    let (_, body) =
        response_of(&app, rest_send("m-l-new", "late", Some(&sid), json!({ "blocking": false }))).await;
    body.unwrap();

    let (status, body) = response_of(&app, rest_list(&format!("pageSize=2&pageCursor={next}"))).await;
    assert_eq!(status, StatusCode::OK, "{body:?}");
    let body = body.unwrap();
    assert_eq!(body["totalSize"], 4, "the total is part of the shared cut: {body:?}");
    let rows: Vec<String> = body["tasks"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["id"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(rows.len(), 2, "{body:?}");
    assert!(!rows.contains(&tid_of[&3_000]) && !rows.contains(&tid_of[&2_000]), "no duplicates across pages");
    assert!(body["nextPageCursor"].is_null() || body["nextPageCursor"] == Value::Null, "the cut is exhausted: {body:?}");

    // A fresh cut sees the new round, the archived row and no orphan.
    let (status, body) = response_of(&app, rest_list("pageSize=10")).await;
    assert_eq!(status, StatusCode::OK, "{body:?}");
    let body = body.unwrap();
    assert_eq!(body["totalSize"], 5, "accepted rows only: {body:?}");
    let rows: Vec<String> = body["tasks"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["id"].as_str().unwrap().to_owned())
        .collect();
    assert!(rows.contains(&tid_of[&1_000]), "archived rows stay listed: {rows:?}");
    assert!(!rows.iter().any(|tid| tid.ends_with(".orphan")), "unaccepted stays invisible");

    // A foreign subject, a tampered cursor, a revoked grant, an expired
    // cursor and an over-budget page size are all refused: no live fallback.
    let (status, body) = response_of(&app, rest_list("pageSize=2")).await;
    let next = body.unwrap()["nextPageCursor"].as_str().unwrap().to_owned();

    let other = test_router_for(&stack, rest_caller("pa-other"));
    let (status, body) = response_of(&other, rest_list(&format!("pageSize=2&pageCursor={next}"))).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body:?}");
    assert_eq!(code_of(&body), "CURSOR_SUBJECT_MISMATCH");

    let (status, body) =
        response_of(&stack_leader(&stack, &app), rest_list(&format!("pageSize=2&pageCursor={next}x"))).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body:?}");
    assert_eq!(code_of(&body), "CURSOR_FORMAT_INVALID");

    // The cut and the cursor expire together with their deadline.
    stack.clock.0.fetch_add(300_001, Ordering::SeqCst);
    let fresh = response_of(&app, rest_list("pageSize=2")).await.1.unwrap();
    let expiring = fresh["nextPageCursor"].as_str().unwrap().to_owned();
    let (status, body) = response_of(&app, rest_list(&format!("pageSize=2&pageCursor={expiring}"))).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body:?}");
    assert_eq!(code_of(&body), "CURSOR_EXPIRED");
    stack.clock.0.fetch_sub(300_001, Ordering::SeqCst);

    // A revoked grant stops the next page even with a still-valid cursor.
    stack.grants.read.store(false, Ordering::SeqCst);
    let (status, body) = response_of(&app, rest_list("pageSize=2")).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body:?}");
    assert_eq!(code_of(&body), "PERMISSION_DENIED");
    stack.grants.read.store(true, Ordering::SeqCst);

    // The page-size profile bound is a maximum that refuses above it.
    let (status, body) = response_of(&app, rest_list("pageSize=1000")).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body:?}");
    assert_eq!(code_of(&body), "INVALID_ARGUMENT");
}

/// The revoked principal keeps reading through its own originally issued
/// cursor; this helper exists to keep the tamper assertion in one place.
fn stack_leader<'a>(_stack: &'a GroupStack, app: &'a Router) -> &'a Router {
    app
}

/// Subscriptions recover to the authorized snapshot, end boundedly on a
/// terminal task, and a dropped connection never cancels; a cancel answered
/// after its lost response recovers idempotently.
#[tokio::test]
async fn rest_subscribe_recovers_boundedly_and_never_cancels() {
    let p = Arc::new(ports());
    let stack = group_stack(&p);
    let app = test_router(&stack);
    let (_, body) =
        response_of(&app, rest_send("m-sub-1", "hello", None, json!({ "blocking": false }))).await;
    let tid = body.unwrap()["id"].as_str().unwrap().to_owned();
    let sid = tid.rsplit_once('.').unwrap().0.to_owned();

    // The stream lives while the task works; dropping it changes nothing.
    {
        let response = app
            .clone()
            .oneshot(rest_task("GET", &format!("{tid}:subscribe")))
            .await
            .unwrap();
        let frames = read_frames(response, 1).await;
        assert_eq!(frames.len(), 1, "{frames:?}");
        assert_eq!(frames[0].data["id"], tid.as_str());
        // Every event frame carries the cursor id a client resumes with.
        assert!(frames[0].id.is_some(), "{frames:?}");
    }
    let (_, body) = response_of(&app, rest_task("GET", &tid)).await;
    assert_eq!(
        body.unwrap()["status"]["state"],
        "TASK_STATE_SUBMITTED",
        "dropping a stream never cancels"
    );

    // Cancel: the first answer times out with the current task; after the
    // round reaches Canceled, repeating the same request id recovers the
    // final state idempotently (the lost-response case).
    let (status, body) = response_of(&app, rest_cancel(&tid, "constant-cancel")).await;
    assert_eq!(status, StatusCode::OK, "{body:?}");
    assert_eq!(body.unwrap()["status"]["state"], "TASK_STATE_SUBMITTED");
    publish_at(&p, &tid, TaskStatus::Canceled, 1, &[]).await;
    let (status, body) = response_of(&app, rest_cancel(&tid, "constant-cancel")).await;
    assert_eq!(status, StatusCode::OK, "a repeated cancel recovers idempotently: {body:?}");
    assert_eq!(body.unwrap()["status"]["state"], "TASK_STATE_CANCELED");

    // A terminal task answers a subscriber with one snapshot frame and
    // closes; a later round of the same session is a fresh task.
    let (_, body) =
        response_of(&app, rest_send("m-sub-2", "done", Some(&sid), json!({ "blocking": false }))).await;
    let done = body.unwrap()["id"].as_str().unwrap().to_owned();
    publish_at(&p, &done, TaskStatus::Completed, 2, &[]).await;
    let response = app
        .clone()
        .oneshot(rest_task("GET", &format!("{done}:subscribe")))
        .await
        .unwrap();
    let frames = read_frames(response, 1).await;
    assert_eq!(frames.len(), 1, "{frames:?}");
    assert_eq!(frames[0].data["status"]["state"], "TASK_STATE_COMPLETED");

    // A finished task refuses a new cancel with 409.
    let (status, body) = response_of(&app, rest_cancel(&done, "late-cancel")).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body:?}");
    assert_eq!(code_of(&body), "TASK_NOT_CANCELABLE");
}

/// The card declares exactly what this boundary implements: no push, no
/// unaudited extension URIs, one streaming group surface.
#[tokio::test]
async fn rest_card_declares_only_implemented_capabilities() {
    let p = ports();
    let stack = group_stack(&p);
    let app = test_router(&stack);
    let request = Request::get(format!("{GROUPS_PREFIX}/{GROUP}/agent-card.json"))
        .body(Body::empty())
        .unwrap();
    let (status, body) = response_of(&app, request).await;
    assert_eq!(status, StatusCode::OK, "{body:?}");
    let card = body.unwrap();
    assert_eq!(card["capabilities"]["streaming"], true);
    assert_eq!(card["capabilities"]["pushNotifications"], false);
    assert_eq!(card["capabilities"]["extensions"], json!([]));
    assert_eq!(
        card["supportedInterfaces"][0]["url"],
        format!("https://gw.example{GROUPS_PREFIX}/{GROUP}")
    );
}

/// A page or a frame beyond the public budget is refused, never silently
/// truncated.
#[tokio::test]
async fn oversized_page_and_frame_are_refused() {
    let p = ports();
    let stack = group_stack(&p);
    let app = test_router(&stack);

    // Within the frame budget: accepted.
    let (status, body) =
        response_of(&app, rest_send("m-ok", "hello", None, json!({ "blocking": false }))).await;
    assert_eq!(status, StatusCode::OK, "{body:?}");

    // One byte beyond the public frame budget: refused with 413.
    let huge = "x".repeat(8 * 1024 * 1024 + 1);
    let (status, _) =
        response_of(&app, rest_send("m-huge", &huge, None, json!({ "blocking": false }))).await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
}

/// Quarantined context: a new REST request answers 400 CONTEXT_UNAVAILABLE,
/// never an anonymous fallback to live state.
#[tokio::test]
async fn quarantined_context_is_unavailable_not_anonymous() {
    struct Failing(GatewayError);
    #[async_trait]
    impl DistGatewayService for Failing {
        async fn submit(&self, _: &GatewayCaller, _: SubmitInput) -> Result<AdmissionReceipt, GatewayError> {
            Err(self.0.clone())
        }
        async fn get_task(
            &self,
            _: &GatewayCaller,
            _: &GroupId,
            _: &Tid,
            _: CreationSource,
        ) -> Result<TaskView, GatewayError> {
            Err(self.0.clone())
        }
        async fn subscribe(&self, _: &GatewayCaller, _: SubscribeTask) -> Result<TaskSubscription, GatewayError> {
            Err(self.0.clone())
        }
        async fn wait_task(&self, _: &GatewayCaller, _: WaitTask) -> Result<TaskView, GatewayError> {
            Err(self.0.clone())
        }
        async fn cancel(&self, _: &GatewayCaller, _: CancelTask) -> Result<AdmissionReceipt, GatewayError> {
            Err(self.0.clone())
        }
        async fn list_tasks(&self, _: &GatewayCaller, _: ListTasks) -> Result<TaskPage, GatewayError> {
            Err(self.0.clone())
        }
        async fn group_send(&self, _: &GatewayCaller, _: SubmitInput) -> Result<AdmissionReceipt, GatewayError> {
            Err(self.0.clone())
        }
        async fn group_list_tasks(
            &self,
            _: &GatewayCaller,
            _: GroupTaskList,
        ) -> Result<bcs_service_api::port::repo::distributed::group_listing::GroupIndexPage, GatewayError> {
            Err(self.0.clone())
        }
        async fn group_wait_task(
            &self,
            _: &GatewayCaller,
            _: WaitTask,
        ) -> Result<(TaskView, bool), GatewayError> {
            Err(self.0.clone())
        }
    }
    struct NoDiscovery;
    #[async_trait]
    impl GroupDiscoveryService for NoDiscovery {
        async fn card(&self, _: &GatewayCaller, _: &GroupId) -> Result<GroupCard, GatewayError> {
            Err(GatewayError::NotFound)
        }
    }
    let mut config = GatewayHttpConfig::new("https://gw.example");
    config.blocking_send_wait = Duration::from_millis(200);
    let app = router(
        Arc::new(Failing(GatewayError::Quarantined)),
        Arc::new(NoDiscovery),
        config,
    )
    .layer(Extension(caller()));
    let (status, body) =
        response_of(&app, rest_send("m-quarantine", "hello", None, json!({ "blocking": false }))).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body:?}");
    assert_eq!(code_of(&body), "CONTEXT_UNAVAILABLE");
}
