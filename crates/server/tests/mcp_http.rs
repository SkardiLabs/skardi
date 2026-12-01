//! End-to-end tests for the `/mcp` streamable-HTTP binding: a real rmcp
//! client over a real TCP socket against the same middleware-wrapped router
//! the binary serves. The transport-level pieces (gate ordering, host
//! allowlist, middleware boundary) are pinned in-crate by `src/mcp/mod.rs`;
//! this suite proves the full stack — rmcp client transport → gate → rmcp
//! server → handler → synthetic dispatch → REST handlers — agrees with it.
//!
//! Harness mirrors `pipelines_http.rs` (products MemTable + one real
//! pipeline) and `jobs_auth_http.rs` (better-auth env lock).

use std::collections::HashMap;
use std::io::Write;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow::array::{Float64Array, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use datafusion::prelude::SessionContext;
use rmcp::model::{
    CallToolRequestParams, CallToolResult, ClientInfo, ClientRequest, CustomRequest,
    ProtocolVersion, ReadResourceRequestParams, ResourceContents,
};
use rmcp::transport::StreamableHttpClientTransport;
use rmcp::transport::streamable_http_client::StreamableHttpClientTransportConfig;
use rmcp::{
    ClientLifecycleMode, ClientServiceExt, RoleClient, ServiceExt, service::RunningService,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use skardi::pipeline::pipeline::{Pipeline, StandardPipeline};
use tempfile::TempDir;

use skardi_server::auth::layer::AuthLayer;
use skardi_server::auth::mode::AuthMode;
use skardi_server::config::{CliArgs, ServerConfig};
use skardi_server::query_audit::QueryAuditStore;
use skardi_server::semantics::SemanticsRegistry;
use skardi_server::server::{AppState, configure_middleware, configure_routes};

fn products_batch() -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("brand", DataType::Utf8, false),
        Field::new("price", DataType::Float64, false),
        Field::new("category", DataType::Utf8, false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![1i64, 2, 3, 4, 5])),
            Arc::new(StringArray::from(vec![
                "Apple", "Sony", "Apple", "Samsung", "Apple",
            ])),
            Arc::new(Float64Array::from(vec![
                1299.0, 199.0, 999.0, 599.0, 2499.0,
            ])),
            Arc::new(StringArray::from(vec![
                "Electronics",
                "Audio",
                "Electronics",
                "Electronics",
                "Electronics",
            ])),
        ],
    )
    .unwrap()
}

/// `AppState` with a `products` MemTable and a real `product-search`
/// pipeline, so `/mcp` tool calls run actual SQL end-to-end.
async fn make_app_state(
    auth_layer: AuthLayer,
    query_audit: Option<Arc<QueryAuditStore>>,
) -> (AppState, TempDir) {
    let tmp = TempDir::new().unwrap();
    let ctx = Arc::new(SessionContext::new());
    ctx.register_batch("products", products_batch()).unwrap();

    let yaml_path = tmp.path().join("product-search.yaml");
    let mut f = std::fs::File::create(&yaml_path).unwrap();
    f.write_all(
        br#"
kind: pipeline
metadata:
  name: "product-search"
  version: "1.0.0"
  description: "Filter products by brand + max price"
spec:
  parameters:
    brand: "Exact brand name; null matches every brand"
  query: |
    SELECT id, brand, price, category
    FROM products
    WHERE brand = {brand} AND price <= {max_price}
    ORDER BY price DESC
"#,
    )
    .unwrap();
    let pipeline = StandardPipeline::load_from_file(&yaml_path, Arc::clone(&ctx))
        .await
        .unwrap();
    let mut pipelines: HashMap<String, StandardPipeline> = HashMap::new();
    pipelines.insert(pipeline.name().to_string(), pipeline);

    // A pipeline literally named `mcp`: its REST route is `/mcp/execute`,
    // one path segment below the MCP mount — the worst-case name for the
    // exact-mount regression test below.
    let mcp_yaml_path = tmp.path().join("mcp.yaml");
    let mut f = std::fs::File::create(&mcp_yaml_path).unwrap();
    f.write_all(
        br#"
kind: pipeline
metadata:
  name: "mcp"
  version: "1.0.0"
  description: "Deliberately named after the MCP mount point"
spec:
  query: |
    SELECT COUNT(*) AS n FROM products WHERE price <= {max_price}
"#,
    )
    .unwrap();
    let mcp_pipeline = StandardPipeline::load_from_file(&mcp_yaml_path, Arc::clone(&ctx))
        .await
        .unwrap();
    pipelines.insert(mcp_pipeline.name().to_string(), mcp_pipeline);

    let engine = Arc::new(skardi::engine::datafusion::DataFusionEngine::new_with_arc(
        Arc::clone(&ctx),
    ));
    let config = ServerConfig {
        pipelines,
        jobs: HashMap::new(),
        webhooks: HashMap::new(),
        data_sources: vec![],
        semantics: SemanticsRegistry::default(),
        args: CliArgs {
            pipeline_path: None,
            jobs_path: None,
            jobs_db_path: None,
            webhooks_path: None,
            ctx_file: None,
            semantics_path: None,
            port: 0,
            query_audit_db: None,
            query_audit_retention_days: None,
            mcp_allowed_hosts: vec![],
            mcp_skills_dir: None,
        },
    };
    let state = AppState::new(
        config,
        engine,
        Arc::clone(&ctx),
        auth_layer,
        None,
        query_audit,
        Default::default(),
    );
    (state, tmp)
}

/// Serve the full app (routes + middleware, exactly what the binary runs) on
/// an ephemeral loopback port. The rmcp client sends `Host: 127.0.0.1:<port>`,
/// which the portless loopback allowlist entry matches.
async fn serve(state: AppState) -> SocketAddr {
    let app = configure_middleware(configure_routes(state));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    addr
}

fn mcp_uri(addr: SocketAddr) -> String {
    format!("http://{addr}/mcp")
}

/// Default rmcp client: negotiates `ProtocolVersion::LATEST` (2025-11-25),
/// so the server serves it in legacy session mode.
async fn connect(addr: SocketAddr) -> RunningService<RoleClient, ()> {
    let transport = StreamableHttpClientTransport::from_uri(mcp_uri(addr));
    ().serve(transport).await.expect("initialize handshake")
}

/// Tool results carry the REST response JSON verbatim as one text block;
/// parse it back out for row-level assertions.
fn result_json(result: &CallToolResult) -> Value {
    let content = serde_json::to_value(&result.content).unwrap();
    let text = content[0]["text"]
        .as_str()
        .unwrap_or_else(|| panic!("expected a text content block: {content}"));
    serde_json::from_str(text)
        .unwrap_or_else(|e| panic!("tool result text is not the REST JSON body ({e}): {text}"))
}

fn call_params(name: &'static str, args: Value) -> CallToolRequestParams {
    CallToolRequestParams::new(name)
        .with_arguments(args.as_object().cloned().expect("literal is an object"))
}

/// Serialized with the same discipline as `jobs_auth_http.rs`: `AuthLayer::
/// build` reads process-global env vars, and `auth::test_env::lock` is
/// `#[cfg(test)]` on the lib, invisible to integration-test binaries.
static ENV_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

async fn better_auth_layer() -> AuthLayer {
    let _env = ENV_LOCK.lock().await;
    unsafe {
        std::env::set_var("AUTH_SECRET", "test-secret-that-is-at-least-32-characters!");
        std::env::set_var("AUTH_DB_PATH", ":memory:");
        std::env::remove_var("AUTH_BASE_URL");
    }
    AuthLayer::build(&AuthMode::BetterAuthDieselSqlite)
        .await
        .unwrap()
}

/// Mint a real user + session, returning the Bearer token.
async fn bearer_token(state: &AppState) -> String {
    use better_auth::{SessionOps, UserOps};
    let auth = state.auth_layer.as_better_auth().unwrap();
    let user = auth
        .database()
        .create_user(better_auth::types_mod::CreateUser {
            name: Some("mcp-e2e".into()),
            email: Some("mcp-e2e@test.com".into()),
            password: Some("password123".into()),
            ..Default::default()
        })
        .await
        .unwrap();
    let session = auth
        .database()
        .create_session(better_auth::types_mod::CreateSession {
            user_id: user.id.clone(),
            expires_at: chrono::Utc::now() + chrono::Duration::hours(1),
            ip_address: None,
            user_agent: None,
            impersonated_by: None,
            active_organization_id: None,
        })
        .await
        .unwrap();
    session.token
}

#[tokio::test]
async fn tools_list_contains_seeded_pipelines_and_builtins() {
    let (state, _tmp) = make_app_state(AuthLayer::None, None).await;
    let client = connect(serve(state).await).await;

    let info = client.peer_info().expect("server info");
    assert!(info.capabilities.tools.is_some(), "tools capability");
    assert!(
        info.instructions.as_deref().is_some_and(|i| !i.is_empty()),
        "instructions should be set"
    );

    let tools = client.list_all_tools().await.unwrap();
    let names: Vec<&str> = tools.iter().map(|t| t.name.as_ref()).collect();
    assert!(names.contains(&"product-search"), "{names:?}");
    assert!(names.contains(&"query"), "{names:?}");
    assert!(names.contains(&"list_data_sources"), "{names:?}");

    client.cancel().await.unwrap();
}

#[tokio::test]
async fn pipeline_call_executes_and_returns_rows() {
    let (state, _tmp) = make_app_state(AuthLayer::None, None).await;
    let client = connect(serve(state).await).await;

    // No tools/list first: per-call name resolution must hold on its own.
    let result = client
        .call_tool(call_params(
            "product-search",
            json!({"brand": "Apple", "max_price": 1500.0}),
        ))
        .await
        .unwrap();
    assert_eq!(result.is_error, Some(false), "{result:?}");
    let body = result_json(&result);
    assert_eq!(body["success"], json!(true), "{body}");
    // Two Apple rows are <= 1500 (ids 1 and 3); id=5 at 2499 is filtered out.
    assert_eq!(body["rows"].as_u64(), Some(2), "{body}");
    assert_eq!(body["data"][0]["id"], json!(1), "{body}");

    client.cancel().await.unwrap();
}

#[tokio::test]
async fn query_round_trips() {
    let (state, _tmp) = make_app_state(AuthLayer::None, None).await;
    let client = connect(serve(state).await).await;

    let result = client
        .call_tool(call_params(
            "query",
            json!({"sql": "SELECT count(*) AS n FROM products"}),
        ))
        .await
        .unwrap();
    assert_eq!(result.is_error, Some(false), "{result:?}");
    let body = result_json(&result);
    assert_eq!(body["data"][0]["n"], json!(5), "{body}");

    client.cancel().await.unwrap();
}

#[tokio::test]
async fn unknown_tool_is_invalid_params() {
    let (state, _tmp) = make_app_state(AuthLayer::None, None).await;
    let client = connect(serve(state).await).await;

    let err = client
        .call_tool(CallToolRequestParams::new("nope"))
        .await
        .unwrap_err();
    let msg = format!("{err}");
    assert!(msg.contains("unknown tool 'nope'"), "{msg}");
    assert!(msg.contains("tools/list"), "should nudge a re-list: {msg}");

    client.cancel().await.unwrap();
}

#[tokio::test]
async fn failing_sql_surfaces_as_is_error_tool_result() {
    let (state, _tmp) = make_app_state(AuthLayer::None, None).await;
    let client = connect(serve(state).await).await;

    // Passes statement validation, fails in the engine — an execution
    // error the model should see and react to, not a protocol error. The
    // REST error envelope arrives verbatim; the engine's own message stays
    // in the server logs by design, so the envelope is what's pinned here.
    let result = client
        .call_tool(call_params(
            "query",
            json!({"sql": "SELECT * FROM no_such_table"}),
        ))
        .await
        .unwrap();
    assert_eq!(result.is_error, Some(true), "{result:?}");
    let content = serde_json::to_string(&result.content).unwrap();
    assert!(content.contains("query_execution_error"), "{content}");

    client.cancel().await.unwrap();
}

#[tokio::test]
async fn auth_forwarding_reaches_the_handlers() {
    let (state, _tmp) = make_app_state(better_auth_layer().await, None).await;
    let token = bearer_token(&state).await;
    let addr = serve(state).await;

    let transport = StreamableHttpClientTransport::from_config(
        StreamableHttpClientTransportConfig::with_uri(mcp_uri(addr)).auth_header(token),
    );
    let client = ().serve(transport).await.expect("bearer initialize");

    // A succeeding query proves `Authorization` survives synthetic dispatch:
    // a dropped header would pass the gate but 401 at handler-level
    // `require_session`, surfacing here as `is_error == Some(true)`.
    let result = client
        .call_tool(call_params("query", json!({"sql": "SELECT 1 AS one"})))
        .await
        .unwrap();
    assert_eq!(result.is_error, Some(false), "{result:?}");

    client.cancel().await.unwrap();
}

#[tokio::test]
async fn anonymous_initialize_is_a_transport_401() {
    let (state, _tmp) = make_app_state(better_auth_layer().await, None).await;
    let addr = serve(state).await;

    // No credential: the handshake itself fails — a transport-level 401,
    // not an open session whose every call errors.
    let transport = StreamableHttpClientTransport::from_uri(mcp_uri(addr));
    assert!(
        ().serve(transport).await.is_err(),
        "anonymous initialize must fail the handshake"
    );

    // An invented Mcp-Session-Id changes nothing: the gate runs before
    // rmcp's session manager, so this is a 401, not a session-lookup error.
    let resp = reqwest::Client::new()
        .post(mcp_uri(addr))
        .header("content-type", "application/json")
        .header("accept", "application/json, text/event-stream")
        .header("mcp-session-id", "11111111-2222-3333-4444-555555555555")
        .body(json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list"}).to_string())
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::UNAUTHORIZED);
}

/// Regression: the MCP service is mounted at exactly `/mcp`, so a pipeline
/// literally named `mcp` keeps its REST surface at `/mcp/execute`. A prefix
/// mount (`nest_service`) would shadow that route from every URL-borne
/// caller — REST, the CLI, and the stdio bridge alike.
#[tokio::test]
async fn pipeline_named_mcp_is_not_shadowed_by_the_mount() {
    let (state, _tmp) = make_app_state(AuthLayer::None, None).await;
    let addr = serve(state).await;

    let resp = reqwest::Client::new()
        .post(format!("http://{addr}/mcp/execute"))
        .header("content-type", "application/json")
        .body(json!({"max_price": 1000.0}).to_string())
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: serde_json::Value = serde_json::from_slice(&resp.bytes().await.unwrap()).unwrap();
    assert_eq!(body["success"], json!(true), "{body}");
    // Three products at or under 1000: Sony 199, Samsung 599, Apple 999.
    assert_eq!(body["data"][0]["n"], json!(3), "{body}");
}

/// rmcp's stateless client is the Discover lifecycle: no `initialize`
/// handshake, no session — `server/discover` negotiates the version and
/// every request carries self-contained `_meta` (SEP-2575).
fn discover_2026_07_28() -> ClientLifecycleMode {
    ClientLifecycleMode::Discover {
        preferred_versions: vec![ProtocolVersion::V_2026_07_28],
    }
}

/// The stateless-protocol regression test: a 2026-07-28 client carries no
/// session, so every request stands alone — `tools/call` must resolve the
/// pipeline per-call with no `tools/list` state to lean on.
#[tokio::test]
async fn stateless_2026_07_28_client_lists_and_calls() {
    let (state, _tmp) = make_app_state(AuthLayer::None, None).await;
    let addr = serve(state).await;

    let transport = StreamableHttpClientTransport::from_uri(mcp_uri(addr));
    let client = ClientInfo::default()
        .serve_with_lifecycle(transport, discover_2026_07_28())
        .await
        .expect("discover startup");
    // Guard the premise: the negotiated version is the stateless protocol
    // (rmcp serves >= 2026-07-28 statelessly regardless of session config).
    assert_eq!(
        client.peer_info().expect("server info").protocol_version,
        ProtocolVersion::V_2026_07_28
    );

    let tools = client.list_all_tools().await.unwrap();
    assert!(
        tools.iter().any(|t| t.name == "product-search"),
        "{tools:?}"
    );

    let result = client
        .call_tool(call_params(
            "product-search",
            json!({"brand": "Sony", "max_price": 500.0}),
        ))
        .await
        .unwrap();
    assert_eq!(result.is_error, Some(false), "{result:?}");
    let body = result_json(&result);
    assert_eq!(body["rows"].as_u64(), Some(1), "{body}");

    client.cancel().await.unwrap();
}

#[tokio::test]
async fn stateless_pipeline_call_records_a_uuid_audit_session_id() {
    let audit_tmp = TempDir::new().unwrap();
    let db_path = audit_tmp.path().join("audit.db");
    let store = Arc::new(QueryAuditStore::open(&db_path).await.unwrap());
    let (state, _tmp) = make_app_state(AuthLayer::None, Some(Arc::clone(&store))).await;
    let addr = serve(state).await;

    // Stateless client: no Mcp-Session-Id anywhere, so the audit id must be
    // the handler's minted per-request UUID.
    let transport = StreamableHttpClientTransport::from_uri(mcp_uri(addr));
    let client = ClientInfo::default()
        .serve_with_lifecycle(transport, discover_2026_07_28())
        .await
        .expect("discover startup");
    let result = client
        .call_tool(call_params(
            "product-search",
            json!({"brand": "Apple", "max_price": 1500.0}),
        ))
        .await
        .unwrap();
    assert_eq!(result.is_error, Some(false), "{result:?}");
    client.cancel().await.unwrap();

    // The ledger's read API is keyed by an already-known session id, and the
    // minted id is exactly what's under test — so read the column raw.
    let conn = tokio_rusqlite::Connection::open(&db_path).await.unwrap();
    let session_ids = conn
        .call(
            |conn| -> Result<Vec<Option<String>>, tokio_rusqlite::rusqlite::Error> {
                let mut stmt = conn.prepare("SELECT session_id FROM query_audit")?;
                let ids = stmt
                    .query_map([], |row| row.get::<_, Option<String>>(0))?
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(ids)
            },
        )
        .await
        .unwrap();
    assert_eq!(session_ids.len(), 1, "{session_ids:?}");
    let sid = session_ids[0]
        .as_deref()
        .expect("the pipeline run must be attributed, not NULL");
    uuid::Uuid::parse_str(sid)
        .unwrap_or_else(|e| panic!("stateless audit id should be a minted UUID ({e}): {sid}"));

    // And it groups: the public read path finds the run under that id.
    let rows = store.list_by_session(sid).await.unwrap();
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(
        rows[0]["statement_kind"],
        json!("pipeline"),
        "{:?}",
        rows[0]
    );
}

// ── Skills over MCP (io.modelcontextprotocol/skills) ─────────────────────

const SKILLS_EXTENSION: &str = "io.modelcontextprotocol/skills";
const ALPHA_URI: &str = "skill://alpha/SKILL.md";

/// The skills the suite serves: a committed tree under `tests/fixtures/skills`,
/// holding exactly what the contract needs — a plain skill with a reference, a
/// SQL fixture and a binary asset, plus an enclosing skill with a nested one.
/// Committed rather than checked out so `cargo test` needs no network, no
/// submodule init and no second repository's CI.
fn fixture_skills_dir() -> PathBuf {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/skills");
    assert!(
        dir.join("alpha/SKILL.md").is_file(),
        "missing skills fixture at {}",
        dir.display()
    );
    dir
}

/// Every regular file under `dir`, relative and `/`-joined, skipping what the
/// server skips: dot-entries and Python bytecode caches. Leaving `__pycache__`
/// in would make "the manifest is complete" fail after anyone runs a fixture's
/// script in place.
fn files_on_disk(dir: &Path) -> Vec<String> {
    fn walk(base: &Path, dir: &Path, out: &mut Vec<String>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let entry = entry.unwrap();
            let name = entry.file_name().into_string().unwrap();
            if name.starts_with('.') || name == "__pycache__" || name.ends_with(".pyc") {
                continue;
            }
            let path = entry.path();
            if path.is_dir() {
                walk(base, &path, out);
            } else {
                let rel = path.strip_prefix(base).unwrap();
                let segments: Vec<String> = rel
                    .components()
                    .map(|c| c.as_os_str().to_string_lossy().into_owned())
                    .collect();
                out.push(segments.join("/"));
            }
        }
    }
    let mut out = Vec::new();
    walk(dir, dir, &mut out);
    out.sort();
    out
}

fn sha256_digest(bytes: &[u8]) -> String {
    format!("sha256:{}", hex::encode(Sha256::digest(bytes)))
}

async fn skills_request(
    client: &RunningService<RoleClient, ClientInfo>,
    method: &str,
    params: Value,
) -> Result<Value, rmcp::ServiceError> {
    let result = client
        .send_request(ClientRequest::CustomRequest(CustomRequest::new(
            method,
            Some(params),
        )))
        .await?;
    Ok(serde_json::to_value(result).unwrap())
}

/// `skills/get` for one skill, as the entry a host would receive.
async fn skill_entry(client: &RunningService<RoleClient, ClientInfo>, uri: &str) -> Value {
    let got = skills_request(client, "skills/get", json!({"uri": uri}))
        .await
        .unwrap();
    assert_eq!(got["resultType"], json!("complete"), "{got}");
    got["skill"].clone()
}

/// The completeness rule, against the bytes on disk: every file the skill's
/// manifest advertises exists under `root` with the digest and size it
/// claims, and the manifest is exactly the directory's file set. This is
/// what keeps a checked-out skills tree honest, so it is shared by the
/// fixture test and the real-checkout one.
fn assert_manifest_matches_disk(entry: &Value, root: &Path) {
    let uri = entry["uri"].as_str().expect("skill uri");
    let prefix = format!(
        "{}/",
        uri.strip_suffix("/SKILL.md")
            .unwrap_or_else(|| panic!("{uri} is not a skill's SKILL.md"))
    );
    let mut served: Vec<String> = Vec::new();
    for resource in entry["resources"].as_array().expect("resources array") {
        let resource_uri = resource["uri"].as_str().unwrap();
        let rel = resource_uri
            .strip_prefix(&prefix)
            .unwrap_or_else(|| panic!("{resource_uri} is outside {uri}"));
        let bytes = std::fs::read(root.join(rel)).unwrap_or_else(|e| panic!("{resource_uri}: {e}"));
        assert_eq!(
            resource["digest"],
            json!(sha256_digest(&bytes)),
            "{resource_uri}"
        );
        assert_eq!(resource["size"], json!(bytes.len()), "{resource_uri}");
        served.push(rel.to_string());
    }
    served.sort();
    assert_eq!(
        served,
        files_on_disk(root),
        "manifest must be complete for {uri}"
    );
}

async fn discover_client(addr: SocketAddr) -> RunningService<RoleClient, ClientInfo> {
    let transport = StreamableHttpClientTransport::from_uri(mcp_uri(addr));
    ClientInfo::default()
        .serve_with_lifecycle(transport, discover_2026_07_28())
        .await
        .expect("discover startup")
}

/// The acceptance path end to end, on the protocol revision the extension
/// is specified against: discovery declares the extension (with the
/// `resources` capability it depends on), `skills/list` carries the fixture
/// skills, `skills/get` returns a complete manifest, and every digest and
/// size matches the bytes on disk — including the `SKILL.md` that
/// `resources/read` returns verbatim.
#[tokio::test]
async fn skills_extension_serves_the_fixture_skills() {
    let skills_dir = fixture_skills_dir();
    let (state, _tmp) = make_app_state(AuthLayer::None, None).await;
    let state = state
        .with_mcp_skills(Some(skills_dir.clone()))
        .await
        .unwrap();
    let addr = serve(state).await;
    let client = discover_client(addr).await;

    let info = client.peer_info().expect("server info");
    assert_eq!(info.protocol_version, ProtocolVersion::V_2026_07_28);
    let extensions = info.capabilities.extensions.as_ref().expect("extensions");
    assert!(extensions.contains_key(SKILLS_EXTENSION), "{extensions:?}");
    assert!(
        info.capabilities.resources.is_some(),
        "the extension requires the resources capability"
    );

    // skills/list carries the fixture skills with their frontmatter verbatim.
    let listed = skills_request(&client, "skills/list", json!({}))
        .await
        .unwrap();
    assert_eq!(listed["resultType"], json!("complete"), "{listed}");
    assert!(
        listed["ttlMs"].is_u64() && listed["cacheScope"].is_string(),
        "{listed}"
    );
    let skills = listed["skills"].as_array().expect("skills array");
    // Every skill in the fixture is served — nothing is dropped silently,
    // and nothing else is added (one page: fewer than PAGE_SIZE). Nested
    // skills are listed flat, under their full path.
    let mut expected: Vec<String> = files_on_disk(&skills_dir)
        .into_iter()
        .filter(|rel| rel.ends_with("SKILL.md"))
        .map(|rel| format!("skill://{rel}"))
        .collect();
    expected.sort();
    let mut served_uris: Vec<String> = skills
        .iter()
        .map(|s| s["uri"].as_str().unwrap().to_string())
        .collect();
    served_uris.sort();
    assert_eq!(served_uris, expected, "skills/list covers the fixture");
    // The nested skill is listed on its own, flat, next to its parent.
    assert!(
        served_uris.contains(&"skill://outer/inner/SKILL.md".to_string()),
        "{served_uris:?}"
    );
    let listed_entry = skills
        .iter()
        .find(|s| s["uri"] == json!(ALPHA_URI))
        .unwrap_or_else(|| panic!("alpha not listed: {listed}"));
    assert_eq!(listed_entry["frontmatter"]["name"], json!("alpha"));
    assert!(listed_entry["frontmatter"]["description"].is_string());

    // skills/get returns the same entry: a complete manifest of the
    // directory, each digest and size computed from the bytes on disk.
    let entry = skill_entry(&client, ALPHA_URI).await;
    assert_eq!(&entry, listed_entry, "list and get describe one entry");
    let skill_root = skills_dir.join("alpha");
    assert_manifest_matches_disk(&entry, &skill_root);

    // The enclosing skill's manifest covers the nested skill's files too.
    let outer = skills_request(
        &client,
        "skills/get",
        json!({"uri": "skill://outer/SKILL.md"}),
    )
    .await
    .unwrap();
    let outer_uris: Vec<&str> = outer["skill"]["resources"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["uri"].as_str().unwrap())
        .collect();
    assert!(
        outer_uris.contains(&"skill://outer/inner/SKILL.md"),
        "{outer_uris:?}"
    );
    assert!(
        outer_uris.contains(&"skill://outer/inner/notes.md"),
        "{outer_uris:?}"
    );

    // resources/read returns SKILL.md verbatim, matching its manifest entry.
    let read = client
        .read_resource(ReadResourceRequestParams::new(ALPHA_URI))
        .await
        .unwrap();
    let on_disk = std::fs::read(skill_root.join("SKILL.md")).unwrap();
    let text = match &read.contents[..] {
        [
            ResourceContents::TextResourceContents {
                text, mime_type, ..
            },
        ] => {
            assert_eq!(mime_type.as_deref(), Some("text/markdown"));
            text.clone()
        }
        other => panic!("expected one text content: {other:?}"),
    };
    assert_eq!(text.as_bytes(), on_disk.as_slice());
    let skill_md_entry = entry["resources"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["uri"] == json!(ALPHA_URI))
        .expect("manifest lists SKILL.md itself");
    assert_eq!(
        skill_md_entry["digest"],
        json!(sha256_digest(text.as_bytes()))
    );

    // resources/list shows every served file — the SKILL.md entries with the
    // spec's recommended metadata, and the supporting files whose URIs the
    // manifest names, so a host without the extension can still find them.
    let resources = client.list_all_resources().await.unwrap();
    let listed_uris: Vec<&str> = resources.iter().map(|r| r.uri.as_str()).collect();
    let listed_skill_md = resources
        .iter()
        .find(|r| r.uri == ALPHA_URI)
        .unwrap_or_else(|| panic!("SKILL.md not in resources/list: {resources:?}"));
    assert_eq!(listed_skill_md.name, "alpha");
    assert_eq!(listed_skill_md.mime_type.as_deref(), Some("text/markdown"));
    assert_eq!(listed_skill_md.size, Some(on_disk.len() as u64));
    assert_eq!(
        listed_skill_md.description.as_deref(),
        entry["frontmatter"]["description"].as_str()
    );
    let guide = resources
        .iter()
        .find(|r| r.uri == "skill://alpha/references/guide.md")
        .unwrap_or_else(|| panic!("reference not listed: {listed_uris:?}"));
    assert_eq!(guide.name, "guide.md");
    assert_eq!(guide.description, None);
    assert_eq!(guide.mime_type.as_deref(), Some("text/markdown"));
    assert_eq!(
        listed_uris.len(),
        files_on_disk(&skills_dir).len(),
        "resources/list covers every served file: {listed_uris:?}"
    );

    // A supporting file is readable at the URI the manifest gives it, and
    // its encoding and media type agree.
    let read = client
        .read_resource(ReadResourceRequestParams::new(
            "skill://alpha/references/guide.md",
        ))
        .await
        .unwrap();
    assert!(
        matches!(
            &read.contents[..],
            [ResourceContents::TextResourceContents { mime_type: Some(mime), .. }]
                if mime == "text/markdown"
        ),
        "{read:?}"
    );
    let read = client
        .read_resource(ReadResourceRequestParams::new(
            "skill://alpha/fixtures/seed.sql",
        ))
        .await
        .unwrap();
    assert!(
        matches!(
            &read.contents[..],
            [ResourceContents::TextResourceContents { mime_type: Some(mime), .. }]
                if mime == "application/sql"
        ),
        "{read:?}"
    );
    let read = client
        .read_resource(ReadResourceRequestParams::new(
            "skill://alpha/assets/logo.bin",
        ))
        .await
        .unwrap();
    assert!(
        matches!(
            &read.contents[..],
            [ResourceContents::BlobResourceContents { mime_type: Some(mime), .. }]
                if mime == "application/octet-stream"
        ),
        "{read:?}"
    );

    client.cancel().await.unwrap();
}

/// The contract, run against the real skills when someone points the suite at
/// a skardi-skills checkout. Ignored by default: it needs a directory this
/// repository does not carry, and the fixture above already proves the
/// contract. Used when changing what gets served — how the real skills behave
/// is not something a synthetic tree can answer.
#[tokio::test]
#[ignore = "needs SKARDI_SKILLS_DIR pointing at a skardi-skills checkout"]
async fn skills_extension_loads_a_real_skardi_skills_checkout() {
    let Some(dir) = std::env::var("SKARDI_SKILLS_DIR")
        .ok()
        .filter(|dir| !dir.trim().is_empty())
    else {
        // CI's coverage job runs `-- --ignored` across the board: absent
        // gating env means SKIP, loudly on stderr — never a panic.
        eprintln!("skipping: set SKARDI_SKILLS_DIR to a skardi-skills checkout to run");
        return;
    };
    let root = PathBuf::from(dir);
    let (state, _tmp) = make_app_state(AuthLayer::None, None).await;
    let state = state.with_mcp_skills(Some(root.clone())).await.unwrap();
    let addr = serve(state).await;
    let client = discover_client(addr).await;

    let listed = skills_request(&client, "skills/list", json!({}))
        .await
        .unwrap();
    let skills = listed["skills"].as_array().expect("skills array");
    assert!(
        !skills.is_empty(),
        "a real checkout must serve at least one skill: {listed}"
    );
    for skill in skills {
        let uri = skill["uri"].as_str().unwrap();
        let entry = skill_entry(&client, uri).await;
        assert_eq!(&entry, skill, "list and get must agree for {uri}");
        let path = uri
            .trim_start_matches("skill://")
            .strip_suffix("/SKILL.md")
            .unwrap_or_else(|| panic!("{uri} is not a skill's SKILL.md"));
        assert_manifest_matches_disk(&entry, &root.join(path));
    }
    client.cancel().await.unwrap();
}

/// The JSON-RPC error a client sees, asserted on the code rather than on
/// `Debug` output, which is not part of rmcp's contract.
fn assert_invalid_params(err: rmcp::ServiceError, what: &str) {
    match err {
        rmcp::ServiceError::McpError(e) => assert_eq!(
            e.code,
            rmcp::model::ErrorCode::INVALID_PARAMS,
            "{what}: {e:?}"
        ),
        other => panic!("{what}: expected a JSON-RPC error, got {other:?}"),
    }
}

#[tokio::test]
async fn skills_get_and_read_reject_unknown_uris_as_invalid_params() {
    let (state, _tmp) = make_app_state(AuthLayer::None, None).await;
    let state = state
        .with_mcp_skills(Some(fixture_skills_dir()))
        .await
        .unwrap();
    let addr = serve(state).await;
    let client = discover_client(addr).await;

    let err = skills_request(
        &client,
        "skills/get",
        json!({"uri": "skill://nope/SKILL.md"}),
    )
    .await
    .unwrap_err();
    assert_invalid_params(err, "skills/get of an unknown skill");
    let err = client
        .read_resource(ReadResourceRequestParams::new("skill://nope/SKILL.md"))
        .await
        .unwrap_err();
    assert_invalid_params(err, "resources/read of an unknown file");

    client.cancel().await.unwrap();
}

/// Without `--mcp-skills-dir` the capabilities are exactly what they were
/// before the extension existed — on both protocol paths — so a client
/// that does not implement it sees no change.
#[tokio::test]
async fn without_a_skills_dir_nothing_is_declared() {
    let (state, _tmp) = make_app_state(AuthLayer::None, None).await;
    let addr = serve(state).await;

    let client = discover_client(addr).await;
    let caps = &client.peer_info().expect("server info").capabilities;
    assert!(caps.resources.is_none(), "{caps:?}");
    assert!(
        caps.extensions
            .as_ref()
            .is_none_or(|e| !e.contains_key(SKILLS_EXTENSION)),
        "{caps:?}"
    );
    assert!(
        skills_request(&client, "skills/list", json!({}))
            .await
            .is_err()
    );
    client.cancel().await.unwrap();

    let legacy = connect(addr).await;
    let caps = &legacy.peer_info().expect("server info").capabilities;
    assert!(caps.resources.is_none(), "{caps:?}");
    legacy.cancel().await.unwrap();
}

/// A legacy (`initialize`) client sees the declaration too; tools are
/// unchanged alongside it.
#[tokio::test]
async fn legacy_initialize_also_declares_the_extension() {
    let (state, _tmp) = make_app_state(AuthLayer::None, None).await;
    let state = state
        .with_mcp_skills(Some(fixture_skills_dir()))
        .await
        .unwrap();
    let addr = serve(state).await;
    let client = connect(addr).await;
    let caps = &client.peer_info().expect("server info").capabilities;
    assert!(
        caps.extensions
            .as_ref()
            .is_some_and(|e| e.contains_key(SKILLS_EXTENSION)),
        "{caps:?}"
    );
    let tools = client.list_all_tools().await.unwrap();
    assert!(
        tools.iter().any(|t| t.name == "product-search"),
        "{tools:?}"
    );
    client.cancel().await.unwrap();
}

/// With auth on, skills sit behind the same Bearer gate as tools: an
/// anonymous `skills/list` is a transport-level 401, and the same request
/// with a token succeeds.
#[tokio::test]
async fn skills_requests_require_the_bearer_token_when_auth_is_on() {
    let (state, _tmp) = make_app_state(better_auth_layer().await, None).await;
    let token = bearer_token(&state).await;
    let state = state
        .with_mcp_skills(Some(fixture_skills_dir()))
        .await
        .unwrap();
    let addr = serve(state).await;

    let resp = reqwest::Client::new()
        .post(mcp_uri(addr))
        .header("content-type", "application/json")
        .header("accept", "application/json, text/event-stream")
        .header("mcp-protocol-version", "2026-07-28")
        .header("mcp-method", "skills/list")
        .body(
            json!({"jsonrpc": "2.0", "id": 1, "method": "skills/list", "params": {"_meta": {
                "io.modelcontextprotocol/protocolVersion": "2026-07-28",
                "io.modelcontextprotocol/clientInfo": {"name": "probe", "version": "0"},
                "io.modelcontextprotocol/clientCapabilities": {}
            }}})
            .to_string(),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::UNAUTHORIZED);

    let transport = StreamableHttpClientTransport::from_config(
        StreamableHttpClientTransportConfig::with_uri(mcp_uri(addr)).auth_header(token),
    );
    let client = ClientInfo::default()
        .serve_with_lifecycle(transport, discover_2026_07_28())
        .await
        .expect("bearer discover");
    let listed = skills_request(&client, "skills/list", json!({}))
        .await
        .unwrap();
    assert!(
        listed["skills"]
            .as_array()
            .is_some_and(|s| s.iter().any(|e| e["uri"] == json!(ALPHA_URI))),
        "{listed}"
    );
    client.cancel().await.unwrap();
}
