use std::{
    collections::VecDeque,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::{Arc, Mutex as StdMutex},
    time::Duration,
};

use axum::{
    Json, Router,
    body::{Body, Bytes},
    extract::DefaultBodyLimit,
    extract::State,
    http::{HeaderMap, StatusCode, Uri},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use codex_api::{Clock, run_with_clock};
use serde_json::{Value, json};
use sqlx::{Connection, sqlite::SqliteConnectOptions};
use tempfile::TempDir;
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::Mutex,
    task::JoinHandle,
    time::{Instant, sleep},
};

const API_KEY: &str = "sk-models-test";
const API_KEY_ID: &str = "models-client";
const ACCESS_TOKEN: &str = "upstream-models-token";
const ACCOUNT_ID: &str = "upstream-models-account";
const ROTATED_ACCESS_TOKEN: &str = "rotated-upstream-models-token";
const MODEL: &str = "gpt-test";
const FALLBACK_MODEL: &str = "fallback-test";
const HIDDEN_MODEL: &str = "hidden-test";
const TEST_TIMEOUT: Duration = Duration::from_secs(8);

#[derive(Clone)]
struct FixedClock(Arc<StdMutex<OffsetDateTime>>);

impl FixedClock {
    fn at(value: &str) -> Self {
        Self(Arc::new(StdMutex::new(
            OffsetDateTime::parse(value, &Rfc3339).expect("valid fixed time"),
        )))
    }

    fn set(&self, value: &str) {
        *self.0.lock().expect("clock lock") =
            OffsetDateTime::parse(value, &Rfc3339).expect("valid fixed time");
    }
}

impl Clock for FixedClock {
    fn now(&self) -> OffsetDateTime {
        *self.0.lock().expect("clock lock")
    }
}

enum ModelsReply {
    Json(Value),
    Image(StatusCode, Value),
    Audio(&'static [u8]),
    Status(StatusCode),
    Raw(&'static str),
}

#[derive(Clone)]
struct UpstreamState {
    replies: Arc<Mutex<VecDeque<ModelsReply>>>,
    requests: Arc<Mutex<Vec<(Uri, HeaderMap, Bytes)>>>,
    oauth_requests: Arc<Mutex<usize>>,
}

struct FakeUpstream {
    address: SocketAddr,
    requests: Arc<Mutex<Vec<(Uri, HeaderMap, Bytes)>>>,
    oauth_requests: Arc<Mutex<usize>>,
    task: JoinHandle<()>,
}

impl FakeUpstream {
    async fn start(replies: Vec<ModelsReply>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind fake upstream");
        let address = listener.local_addr().expect("fake upstream address");
        let requests = Arc::new(Mutex::new(Vec::new()));
        let oauth_requests = Arc::new(Mutex::new(0));
        let state = UpstreamState {
            replies: Arc::new(Mutex::new(replies.into())),
            requests: Arc::clone(&requests),
            oauth_requests: Arc::clone(&oauth_requests),
        };
        let app = Router::new()
            .route("/models", get(upstream_handler))
            .route("/wham/usage", get(upstream_handler))
            .route("/backend-api/wham/usage", get(upstream_handler))
            .route("/backend-api/settings/voices", get(upstream_handler))
            .route("/images/generations", post(upstream_handler))
            .route("/images/edits", post(upstream_handler))
            .route(
                "/backend-api/pronunciation/synthesize",
                post(upstream_handler),
            )
            .route("/backend-api/transcribe", post(upstream_handler))
            .route("/oauth/token", post(upstream_oauth))
            .layer(DefaultBodyLimit::disable())
            .with_state(state);
        let task = tokio::spawn(async move {
            axum::serve(listener, app)
                .await
                .expect("serve fake upstream");
        });
        Self {
            address,
            requests,
            oauth_requests,
            task,
        }
    }

    fn base_url(&self) -> String {
        format!("http://{}", self.address)
    }

    async fn requests(&self) -> Vec<(Uri, HeaderMap, Bytes)> {
        self.requests.lock().await.clone()
    }

    async fn oauth_requests(&self) -> usize {
        *self.oauth_requests.lock().await
    }
}

async fn upstream_oauth(State(state): State<UpstreamState>) -> Json<Value> {
    *state.oauth_requests.lock().await += 1;
    Json(json!({
        "access_token": ROTATED_ACCESS_TOKEN,
        "refresh_token": "rotated-refresh-token"
    }))
}

impl Drop for FakeUpstream {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn upstream_handler(
    State(state): State<UpstreamState>,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    state.requests.lock().await.push((uri, headers, body));
    match state
        .replies
        .lock()
        .await
        .pop_front()
        .expect("fake models reply exhausted")
    {
        ModelsReply::Json(value) => Json(value).into_response(),
        ModelsReply::Image(status, value) => Response::builder()
            .status(status)
            .header("content-type", "application/json; charset=utf-8")
            .header("x-codex-imagegen-request-id", "image-request-test")
            .body(Body::from(value.to_string()))
            .expect("build image upstream response"),
        ModelsReply::Audio(bytes) => {
            ([(http::header::CONTENT_TYPE, "audio/mpeg")], bytes).into_response()
        }
        ModelsReply::Status(status) => status.into_response(),
        ModelsReply::Raw(body) => Response::builder()
            .header("content-type", "application/json")
            .body(Body::from(body))
            .expect("build raw upstream response"),
    }
}

struct Fixture {
    _directory: TempDir,
    config_path: PathBuf,
    database_path: PathBuf,
}

impl Fixture {
    fn new(upstream: &FakeUpstream) -> Self {
        Self::with_fallback(upstream, true, "")
    }

    fn without_fallback(upstream: &FakeUpstream) -> Self {
        Self::with_fallback(upstream, false, "")
    }

    fn for_audio(upstream: &FakeUpstream) -> Self {
        Self::with_fallback(upstream, true, "/backend-api/codex")
    }

    fn with_fallback(upstream: &FakeUpstream, fallback_configured: bool, base_path: &str) -> Self {
        let directory = tempfile::tempdir().expect("create models fixture");
        let config_path = directory.path().join("config.toml");
        let auth_path = directory.path().join("auth.json");
        let database_path = directory.path().join("state.sqlite3");
        std::fs::write(
            &auth_path,
            json!({
                "auth_mode": "chatgpt",
                "OPENAI_API_KEY": null,
                "tokens": {
                    "id_token": "unused-id-token",
                    "access_token": ACCESS_TOKEN,
                    "refresh_token": "unused-refresh-token",
                    "account_id": ACCOUNT_ID
                },
                "last_refresh": "2026-08-10T00:00:00Z"
            })
            .to_string(),
        )
        .expect("write auth seed");
        let listen = unused_address();
        let fallback = if fallback_configured {
            format!("fallback_model = \"{FALLBACK_MODEL}\"\n\n")
        } else {
            String::new()
        };
        std::fs::write(
            &config_path,
            format!(
                r#"{fallback}[server]
listen = "{listen}"
enable_websockets = false

[state]
path = "{}"

[upstream]
base_url = "{}{base_path}"
oauth_token_url = "{}/oauth/token"
accounts.default = "{}"
supports_websockets = false

[[api_keys]]
id = "{API_KEY_ID}"
secret = "{API_KEY}"
weekly_limit_usd = "1.00"
hard_limit_usd = "2.00"

[model_prices."{MODEL}"]
input_usd_per_million = "1.00"
cached_input_usd_per_million = "0.10"
output_usd_per_million = "6.00"

[model_prices."{FALLBACK_MODEL}"]
input_usd_per_million = "0.10"
cached_input_usd_per_million = "0.01"
output_usd_per_million = "0.20"

[model_prices."{HIDDEN_MODEL}"]
input_usd_per_million = "1.00"
cached_input_usd_per_million = "0.10"
output_usd_per_million = "6.00"
"#,
                database_path.display(),
                upstream.base_url(),
                upstream.base_url(),
                auth_path.display(),
            ),
        )
        .expect("write models config");
        Self {
            _directory: directory,
            config_path,
            database_path,
        }
    }

    async fn start(&self, clock: FixedClock) -> Relay {
        let contents = std::fs::read_to_string(&self.config_path).expect("read models config");
        let listen = contents
            .lines()
            .find_map(|line| line.strip_prefix("listen = \"")?.strip_suffix('"'))
            .expect("configured listen")
            .parse()
            .expect("valid listen address");
        let config_path = self.config_path.clone();
        let task = tokio::spawn(async move { run_with_clock(&config_path, Arc::new(clock)).await });
        wait_until_listening(&task, listen).await;
        Relay { listen, task }
    }
}

struct Relay {
    listen: SocketAddr,
    task: JoinHandle<anyhow::Result<()>>,
}

impl Relay {
    fn url(&self, path: &str) -> String {
        format!("http://{}{}", self.listen, path)
    }
}

impl Drop for Relay {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn catalog() -> Value {
    json!({
        "models": [
            {
                "slug": MODEL,
                "display_name": "GPT Test",
                "description": "primary model",
                "default_reasoning_level": "medium",
                "supported_reasoning_levels": [{"effort": "medium", "description": "Medium"}],
                "visibility": "list",
                "supported_in_api": false,
                "priority": 1,
                "context_window": 272000,
                "id": "must-be-overwritten",
                "owned_by": "must-be-overwritten"
            },
            {
                "slug": FALLBACK_MODEL,
                "display_name": "Fallback Test",
                "visibility": "list",
                "supported_in_api": true,
                "priority": 2,
                "context_window": 128000
            },
            {
                "slug": HIDDEN_MODEL,
                "display_name": "Hidden Test",
                "visibility": "hide",
                "supported_in_api": true,
                "priority": 3
            },
            {
                "slug": "unpriced-test",
                "display_name": "Unpriced Test",
                "visibility": "list",
                "supported_in_api": true,
                "priority": 4
            }
        ]
    })
}

fn unused_address() -> SocketAddr {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("reserve port");
    listener.local_addr().expect("reserved address")
}

async fn wait_until_listening(task: &JoinHandle<anyhow::Result<()>>, listen: SocketAddr) {
    let deadline = Instant::now() + TEST_TIMEOUT;
    loop {
        assert!(!task.is_finished(), "codex-api exited before listening");
        if TcpStream::connect(listen).await.is_ok() {
            return;
        }
        assert!(Instant::now() < deadline, "codex-api did not start in time");
        sleep(Duration::from_millis(20)).await;
    }
}

fn client() -> reqwest::Client {
    reqwest::Client::builder()
        .timeout(TEST_TIMEOUT)
        .build()
        .expect("build test client")
}

fn account_usage() -> Value {
    json!({
        "plan_type": "pro",
        "rate_limit": {
            "allowed": true,
            "limit_reached": false,
            "primary_window": {
                "used_percent": 23, "limit_window_seconds": 18000, "reset_at": 1786365296
            },
            "secondary_window": {
                "used_percent": 67, "limit_window_seconds": 604800, "reset_at": 1786883696
            }
        },
        "credits": {"has_credits": true, "unlimited": false, "balance": "12.50"},
        "additional_rate_limits": [{
            "limit_name": "Spark", "metered_feature": "spark",
            "rate_limit": {"allowed": false, "limit_reached": true}
        }],
        "user_id": "private-user-id"
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn usage_cli_queries_live_account_limits_through_the_authenticated_relay() {
    let upstream = FakeUpstream::start(vec![ModelsReply::Json(account_usage())]).await;
    let fixture = Fixture::new(&upstream);
    let relay = fixture.start(FixedClock::at("2026-08-10T12:00:00Z")).await;
    // Account limits remain inspectable even when the proxy key has exhausted its quota.
    record_spend(&fixture.database_path, 3_000_000_000).await;
    let unauthorized = get_models(&relay, "/v1/usage", "wrong-key").await;
    assert_eq!(unauthorized.status(), StatusCode::UNAUTHORIZED);
    assert!(upstream.requests().await.is_empty());

    let output = tokio::process::Command::new(env!("CARGO_BIN_EXE_codex-api"))
        .arg("--config")
        .arg(&fixture.config_path)
        .arg("usage")
        .env("TZ", "SGT-8")
        .output()
        .await
        .expect("run usage CLI");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8(output.stdout).expect("UTF-8 usage output");
    for expected in [
        "pro",
        "5h",
        "7d",
        "23.0%",
        "67.0%",
        "+08:00",
        "12.50",
        "Spark",
        "limit reached",
    ] {
        assert!(stdout.contains(expected), "missing {expected}: {stdout}");
    }
    for secret in [API_KEY, ACCESS_TOKEN, ACCOUNT_ID, "private-user-id"] {
        assert!(!stdout.contains(secret), "usage disclosed {secret}");
    }
    let requests = upstream.requests().await;
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].0.path(), "/wham/usage");
    assert_eq!(
        requests[0].1["authorization"],
        format!("Bearer {ACCESS_TOKEN}")
    );
    assert_eq!(requests[0].1["chatgpt-account-id"], ACCOUNT_ID);
    let mut db = sqlx::SqliteConnection::connect_with(
        &SqliteConnectOptions::new().filename(&fixture.database_path),
    )
    .await
    .expect("open state");
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM request_ledger")
        .fetch_one(&mut db)
        .await
        .expect("count ledger rows");
    assert_eq!(count, 1, "usage must not create accounting entries");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn usage_refreshes_credentials_and_fetches_each_snapshot_without_caching() {
    let upstream = FakeUpstream::start(vec![
        ModelsReply::Status(StatusCode::UNAUTHORIZED),
        ModelsReply::Json(account_usage()),
        ModelsReply::Json(json!({"plan_type": "free", "rate_limit": null})),
    ])
    .await;
    let fixture = Fixture::new(&upstream);
    let config = std::fs::read_to_string(&fixture.config_path).expect("read config");
    std::fs::write(
        &fixture.config_path,
        config.replace(
            &format!("base_url = \"{}\"", upstream.base_url()),
            &format!("base_url = \"{}/backend-api/codex/\"", upstream.base_url()),
        ),
    )
    .expect("set Codex upstream base path");
    let relay = fixture.start(FixedClock::at("2026-08-10T12:00:00Z")).await;
    let first = get_models(&relay, "/v1/usage", API_KEY).await;
    assert_eq!(first.status(), StatusCode::OK);
    let body: Value = first.json().await.expect("usage JSON");
    assert_eq!(body["plan_type"], "pro");
    assert!(body.get("user_id").is_none());
    assert_eq!(upstream.oauth_requests().await, 1);
    let requests = upstream.requests().await;
    assert_eq!(requests[0].0.path(), "/backend-api/wham/usage");
    assert_eq!(
        requests[1].1["authorization"],
        format!("Bearer {ROTATED_ACCESS_TOKEN}")
    );
    let second: Value = get_models(&relay, "/v1/usage", API_KEY)
        .await
        .json()
        .await
        .expect("second snapshot");
    assert_eq!(second["plan_type"], "free");
    assert!(second["rate_limit"].is_null());
    assert_eq!(upstream.requests().await.len(), 3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn usage_reports_upstream_failures_without_disclosing_response_bodies() {
    let upstream = FakeUpstream::start(vec![
        ModelsReply::Status(StatusCode::INTERNAL_SERVER_ERROR),
        ModelsReply::Raw("private-upstream-error"),
        ModelsReply::Json(json!({"unexpected": "payload"})),
        ModelsReply::Status(StatusCode::UNAUTHORIZED),
        ModelsReply::Status(StatusCode::UNAUTHORIZED),
    ])
    .await;
    let fixture = Fixture::new(&upstream);
    let relay = fixture.start(FixedClock::at("2026-08-10T12:00:00Z")).await;
    for _ in 0..4 {
        let response = get_models(&relay, "/v1/usage", API_KEY).await;
        assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
        let body: Value = response.json().await.expect("error JSON");
        assert_eq!(body["error"]["message"], "Upstream usage request failed");
    }
    assert_eq!(upstream.oauth_requests().await, 1);
}

async fn get_models(relay: &Relay, path: &str, api_key: &str) -> reqwest::Response {
    client()
        .get(relay.url(path))
        .bearer_auth(api_key)
        .send()
        .await
        .expect("send models request")
}

async fn record_spend(path: &Path, cost_nano_usd: i64) {
    let mut database = sqlx::SqliteConnection::connect_with(
        &SqliteConnectOptions::new()
            .filename(path)
            .create_if_missing(false),
    )
    .await
    .expect("open state database");
    sqlx::query(
        "INSERT INTO request_ledger (requested_at_ms, finished_at_ms, api_key_id, model, \
         api_protocol, transport, cost_nano_usd, duration_ms, status, http_status) \
         VALUES (1786356000000, 1786356000000, ?, ?, 'responses', 'http_sse', ?, 0, \
         'completed', 200)",
    )
    .bind(API_KEY_ID)
    .bind(MODEL)
    .bind(cost_nano_usd)
    .execute(&mut database)
    .await
    .expect("insert accounted spend");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn models_follow_upstream_visibility_local_pricing_and_live_quota_state() {
    let upstream = FakeUpstream::start(vec![ModelsReply::Json(catalog())]).await;
    let fixture = Fixture::new(&upstream);
    let clock = FixedClock::at("2026-08-10T12:00:00Z");
    let relay = fixture.start(clock).await;

    let unauthorized = get_models(&relay, "/v1/models", "wrong-key").await;
    assert_eq!(unauthorized.status(), StatusCode::UNAUTHORIZED);

    let (first, second) = tokio::join!(
        get_models(&relay, "/v1/models", API_KEY),
        get_models(&relay, "/v1/models", API_KEY),
    );
    assert_eq!(first.status(), StatusCode::OK);
    assert_eq!(second.status(), StatusCode::OK);
    let body: Value = first.json().await.expect("decode models response");
    assert_eq!(body["object"], "list");
    assert_eq!(body["data"].as_array().expect("models array").len(), 2);
    assert_eq!(body["data"][0]["id"], MODEL);
    assert_eq!(body["data"][0]["object"], "model");
    assert_eq!(body["data"][0]["created"], 0);
    assert_eq!(body["data"][0]["owned_by"], "openai");
    assert_eq!(body["data"][0]["context_window"], 272000);
    assert_eq!(body["data"][0]["supported_in_api"], false);
    assert_eq!(body["data"][0]["description"], "primary model");
    assert_eq!(body["data"][1]["id"], FALLBACK_MODEL);

    let detail = get_models(&relay, &format!("/v1/models/{MODEL}"), API_KEY).await;
    assert_eq!(detail.status(), StatusCode::OK);
    assert_eq!(detail.json::<Value>().await.unwrap()["id"], MODEL);
    let missing = get_models(&relay, "/v1/models/unpriced-test", API_KEY).await;
    assert_eq!(missing.status(), StatusCode::NOT_FOUND);
    let missing_body: Value = missing.json().await.expect("decode missing error");
    assert_eq!(missing_body["error"]["code"], "model_not_found");
    assert_eq!(missing_body["error"]["param"], "model");

    record_spend(&fixture.database_path, 1_000_000_000).await;
    let fallback_body: Value = get_models(&relay, "/v1/models", API_KEY)
        .await
        .json()
        .await
        .expect("decode fallback models");
    assert_eq!(fallback_body["data"].as_array().unwrap().len(), 1);
    assert_eq!(fallback_body["data"][0]["id"], FALLBACK_MODEL);
    assert_eq!(
        get_models(&relay, &format!("/v1/models/{MODEL}"), API_KEY)
            .await
            .status(),
        StatusCode::NOT_FOUND
    );

    record_spend(&fixture.database_path, 1_000_000_000).await;
    let blocked_body: Value = get_models(&relay, "/v1/models", API_KEY)
        .await
        .json()
        .await
        .expect("decode blocked models");
    assert_eq!(blocked_body, json!({"object": "list", "data": []}));

    let requests = upstream.requests().await;
    assert_eq!(requests.len(), 1, "catalog requests should share the cache");
    assert_eq!(requests[0].0.query(), Some("client_version=0.169.1"));
    assert_eq!(
        requests[0].1["authorization"],
        format!("Bearer {ACCESS_TOKEN}")
    );
    assert_eq!(requests[0].1["chatgpt-account-id"], ACCOUNT_ID);
    assert_eq!(requests[0].1["version"], "0.169.1");
    assert_eq!(
        requests[0].1["user-agent"],
        "codex_cli_rs/0.169.1 (codex-api)"
    );
    assert_eq!(requests[0].1["accept"], "application/json");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn expired_models_cache_returns_502_instead_of_stale_data() {
    let upstream = FakeUpstream::start(vec![
        ModelsReply::Json(catalog()),
        ModelsReply::Status(StatusCode::SERVICE_UNAVAILABLE),
    ])
    .await;
    let fixture = Fixture::new(&upstream);
    let clock = FixedClock::at("2026-08-10T12:00:00Z");
    let relay = fixture.start(clock.clone()).await;

    assert_eq!(
        get_models(&relay, "/v1/models", API_KEY).await.status(),
        StatusCode::OK
    );
    clock.set("2026-08-10T12:59:59Z");
    assert_eq!(
        get_models(&relay, "/v1/models", API_KEY).await.status(),
        StatusCode::OK
    );
    assert_eq!(upstream.requests().await.len(), 1);

    clock.set("2026-08-10T13:00:00Z");
    let failed = get_models(&relay, "/v1/models", API_KEY).await;
    assert_eq!(failed.status(), StatusCode::BAD_GATEWAY);
    let body: Value = failed.json().await.expect("decode gateway error");
    assert_eq!(body["error"]["code"], "upstream_error");
    assert_eq!(upstream.requests().await.len(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn soft_exhaustion_without_fallback_returns_an_empty_list_without_contacting_upstream() {
    let upstream = FakeUpstream::start(Vec::new()).await;
    let fixture = Fixture::without_fallback(&upstream);
    let relay = fixture.start(FixedClock::at("2026-08-10T12:00:00Z")).await;
    record_spend(&fixture.database_path, 1_000_000_000).await;

    let response = get_models(&relay, "/v1/models", API_KEY).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.json::<Value>().await.unwrap(),
        json!({"object": "list", "data": []})
    );
    assert!(upstream.requests().await.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn models_retry_once_with_refreshed_credentials_after_upstream_401() {
    let upstream = FakeUpstream::start(vec![
        ModelsReply::Status(StatusCode::UNAUTHORIZED),
        ModelsReply::Json(catalog()),
    ])
    .await;
    let fixture = Fixture::new(&upstream);
    let relay = fixture.start(FixedClock::at("2026-08-10T12:00:00Z")).await;

    assert_eq!(
        get_models(&relay, "/v1/models", API_KEY).await.status(),
        StatusCode::OK
    );
    let requests = upstream.requests().await;
    assert_eq!(requests.len(), 2);
    assert_eq!(
        requests[0].1["authorization"],
        format!("Bearer {ACCESS_TOKEN}")
    );
    assert_eq!(
        requests[1].1["authorization"],
        format!("Bearer {ROTATED_ACCESS_TOKEN}")
    );
    assert_eq!(upstream.oauth_requests().await, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn invalid_upstream_models_payload_returns_502() {
    let upstream = FakeUpstream::start(vec![ModelsReply::Raw("not-json")]).await;
    let fixture = Fixture::new(&upstream);
    let relay = fixture.start(FixedClock::at("2026-08-10T12:00:00Z")).await;

    let response = get_models(&relay, "/v1/models", API_KEY).await;
    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
    assert_eq!(
        response.json::<Value>().await.unwrap()["error"]["code"],
        "upstream_error"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_images_forward_json_headers_and_upstream_status_without_text_quota() {
    let success = json!({"data": [{"b64_json": "generated-image"}]});
    let error = json!({"error": {"message": "image service unavailable"}});
    let upstream = FakeUpstream::start(vec![
        ModelsReply::Image(StatusCode::OK, success.clone()),
        ModelsReply::Image(StatusCode::SERVICE_UNAVAILABLE, error.clone()),
    ])
    .await;
    let fixture = Fixture::new(&upstream);
    let relay = fixture.start(FixedClock::at("2026-08-10T12:00:00Z")).await;
    record_spend(&fixture.database_path, 2_000_000_000).await;

    for (operation, expected_status, expected_body) in [
        ("generations", StatusCode::OK, success),
        ("edits", StatusCode::SERVICE_UNAVAILABLE, error),
    ] {
        let mut payload = json!({
            "model": "gpt-image-2",
            "prompt": "Draw a blue square",
            "quality": "medium",
            "size": "1024x1024",
            "background": "opaque"
        });
        if operation == "edits" {
            payload["images"] = json!([{
                "image_url": format!("data:image/png;base64,{}", "A".repeat(3 * 1024 * 1024))
            }]);
        }
        let url = relay.url(&format!("/v1/images/{operation}"));
        let unauthorized = client()
            .post(&url)
            .bearer_auth("wrong-key")
            .json(&payload)
            .send()
            .await
            .unwrap();
        assert_eq!(unauthorized.status(), StatusCode::UNAUTHORIZED);

        let response = client()
            .post(&url)
            .bearer_auth(API_KEY)
            .header("x-codex-image-turn-id", "image-turn-test")
            .json(&payload)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), expected_status);
        assert_eq!(
            response.headers()["content-type"],
            "application/json; charset=utf-8"
        );
        assert_eq!(
            response.headers()["x-codex-imagegen-request-id"],
            "image-request-test"
        );
        assert_eq!(response.json::<Value>().await.unwrap(), expected_body);

        let requests = upstream.requests().await;
        let (uri, headers, body) = requests.last().unwrap();
        assert_eq!(uri.path(), format!("/images/{operation}"));
        assert_eq!(headers["authorization"], format!("Bearer {ACCESS_TOKEN}"));
        assert_eq!(headers["chatgpt-account-id"], ACCOUNT_ID);
        assert_eq!(headers["accept"], "application/json");
        assert_eq!(headers["x-codex-image-turn-id"], "image-turn-test");
        assert_eq!(serde_json::from_slice::<Value>(body).unwrap(), payload);
    }
    assert_eq!(upstream.requests().await.len(), 2);
    let mut database = sqlx::SqliteConnection::connect_with(
        &SqliteConnectOptions::new().filename(&fixture.database_path),
    )
    .await
    .unwrap();
    let count: (i64,) = sqlx::query_as("SELECT COUNT(*) FROM request_ledger")
        .fetch_one(&mut database)
        .await
        .unwrap();
    assert_eq!(count.0, 1, "images must not write quota entries");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_images_retry_with_refreshed_credentials_after_upstream_401() {
    let upstream = FakeUpstream::start(vec![
        ModelsReply::Status(StatusCode::UNAUTHORIZED),
        ModelsReply::Image(StatusCode::OK, json!({"data": []})),
    ])
    .await;
    let fixture = Fixture::new(&upstream);
    let relay = fixture.start(FixedClock::at("2026-08-10T12:00:00Z")).await;
    let response = client()
        .post(relay.url("/v1/images/generations"))
        .bearer_auth(API_KEY)
        .json(&json!({"model": "gpt-image-2", "prompt": "A square"}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let requests = upstream.requests().await;
    assert_eq!(requests.len(), 2);
    assert_eq!(
        requests[0].1["authorization"],
        format!("Bearer {ACCESS_TOKEN}")
    );
    assert_eq!(
        requests[1].1["authorization"],
        format!("Bearer {ROTATED_ACCESS_TOKEN}")
    );
    assert_eq!(upstream.oauth_requests().await, 1);
}

#[tokio::test]
async fn speech_serves_raw_and_encoded_mp3_and_mirrors_the_voice_catalog() {
    let mp3 = b"ID3 test MP3 data";
    let upstream = FakeUpstream::start(vec![
        ModelsReply::Json(json!({
            "selected": "voice-a",
            "voices": [
                {
                    "voice": "voice-a",
                    "name": "Test voice"
                }
            ]
        })),
        ModelsReply::Audio(mp3),
        ModelsReply::Json(
            json!({"base64": "SUQzIHRlc3QgTVAzIGRhdGE=", "contentType": "audio/mpeg"}),
        ),
    ])
    .await;
    let fixture = Fixture::for_audio(&upstream);
    let relay = fixture.start(FixedClock::at("2026-08-10T12:00:00Z")).await;
    let voices = client()
        .get(relay.url("/v1/audio/voices?model=mlx-community%2FKokoro-82M-bf16"))
        .bearer_auth(API_KEY)
        .send()
        .await
        .unwrap();
    assert_eq!(voices.status(), StatusCode::OK);
    let voices: Value = voices.json().await.unwrap();
    assert_eq!(voices["object"], "list");
    assert_eq!(voices["selected"], "voice-a");
    assert_eq!(voices["data"][0]["id"], "voice-a");
    assert_eq!(voices["data"][0]["voice"], "voice-a");
    assert_eq!(voices["data"][0]["name"], "Test voice");
    let url = relay.url("/v1/audio/speech");
    assert_eq!(
        client().post(&url).send().await.unwrap().status(),
        StatusCode::UNAUTHORIZED
    );
    let request = json!({
        "model": "mlx-community/Kokoro-82M-bf16", "voice": "default",
        "input": "你好", "response_format": "mp3",
    });
    for _ in 0..2 {
        let response = client()
            .post(&url)
            .bearer_auth(API_KEY)
            .json(&request)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()["content-type"], "audio/mpeg");
        assert_eq!(response.bytes().await.unwrap().as_ref(), mp3);
    }
    let requests = upstream.requests().await;
    assert_eq!(requests.len(), 3);
    assert_eq!(requests[0].0.path(), "/backend-api/settings/voices");
    assert_eq!(requests[0].0.query(), None);
    for (uri, headers, body) in requests.into_iter().skip(1) {
        assert_eq!(
            uri.path_and_query().unwrap(),
            "/backend-api/pronunciation/synthesize?format=mp3"
        );
        assert_eq!(headers["authorization"], format!("Bearer {ACCESS_TOKEN}"));
        assert_eq!(headers["chatgpt-account-id"], ACCOUNT_ID);
        assert_eq!(
            serde_json::from_slice::<Value>(&body).unwrap(),
            json!({"text": "你好", "speed": 1})
        );
    }
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_codex-api"))
        .arg("--config")
        .arg(&fixture.config_path)
        .arg("audio-logs")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let logs = String::from_utf8(output.stdout).unwrap();
    assert!(logs.contains("/v1/audio/speech"), "{logs}");
    assert!(!logs.contains("/v1/audio/voices"), "{logs}");
}

#[tokio::test]
async fn transcription_rebuilds_multipart_after_refresh_and_only_returns_text() {
    let audio = b"\x1a\x45\xdf\xa3 clip";
    let upstream = FakeUpstream::start(vec![
        ModelsReply::Status(StatusCode::UNAUTHORIZED),
        ModelsReply::Json(json!({"text": "你好", "asset_pointer": "internal asset"})),
        ModelsReply::Status(StatusCode::TOO_MANY_REQUESTS),
        ModelsReply::Status(StatusCode::FORBIDDEN),
    ])
    .await;
    let fixture = Fixture::for_audio(&upstream);
    let relay = fixture.start(FixedClock::at("2026-08-10T12:00:00Z")).await;
    let send = |format: Option<&'static str>, filename, mime| {
        let mut form = reqwest::multipart::Form::new()
            .text("model", "mlx-community/whisper-large-v3-turbo-asr-fp16")
            .text("language", "zh")
            .part(
                "file",
                reqwest::multipart::Part::bytes(audio.as_slice())
                    .file_name(filename)
                    .mime_str(mime)
                    .unwrap(),
            );
        if let Some(format) = format {
            form = form.text("response_format", format);
        }
        client()
            .post(relay.url("/v1/audio/transcriptions"))
            .bearer_auth(API_KEY)
            .multipart(form)
            .send()
    };
    let webm = |format| send(Some(format), "speech.webm", "audio/webm; codecs=opus");
    assert_eq!(
        webm("text").await.unwrap().status(),
        StatusCode::BAD_REQUEST
    );
    let response = webm("json").await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.json::<Value>().await.unwrap(),
        json!({"text": "你好"})
    );
    assert_eq!(
        send(None, "speech.m4a", "audio/m4a")
            .await
            .unwrap()
            .status(),
        StatusCode::TOO_MANY_REQUESTS
    );
    let forbidden = webm("json").await.unwrap();
    assert_eq!(forbidden.status(), StatusCode::BAD_GATEWAY);
    assert_eq!(
        forbidden.json::<Value>().await.unwrap()["error"]["code"],
        "upstream_error"
    );
    let requests = upstream.requests().await;
    assert_eq!(requests.len(), 4);
    for ((uri, headers, body), token) in
        requests
            .into_iter()
            .zip([ACCESS_TOKEN, ROTATED_ACCESS_TOKEN, ROTATED_ACCESS_TOKEN])
    {
        assert_eq!(uri.path(), "/backend-api/transcribe");
        assert_eq!(headers["authorization"], format!("Bearer {token}"));
        assert_eq!(headers["chatgpt-account-id"], ACCOUNT_ID);
        assert!(
            body.windows(audio.len()).any(|chunk| chunk == audio),
            "upstream request did not contain the uploaded audio"
        );
    }
    assert_eq!(upstream.oauth_requests().await, 1);

    let mut database = sqlx::SqliteConnection::connect_with(
        &SqliteConnectOptions::new()
            .filename(&fixture.database_path)
            .read_only(true),
    )
    .await
    .unwrap();
    let rows: Vec<(String, String, i64)> = sqlx::query_as(
        "SELECT api_key_id, endpoint, http_status FROM audio_request_logs ORDER BY id",
    )
    .fetch_all(&mut database)
    .await
    .unwrap();
    assert_eq!(
        rows,
        [400, 200, 429, 502].map(|status| {
            (
                API_KEY_ID.to_owned(),
                "/v1/audio/transcriptions".to_owned(),
                status,
            )
        })
    );
    let text_requests: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM request_logs")
        .fetch_one(&mut database)
        .await
        .unwrap();
    assert_eq!(text_requests, 0);
}

#[tokio::test]
async fn transcription_limits_the_multipart_body_before_sending_upstream() {
    let upstream = FakeUpstream::start(vec![]).await;
    let fixture = Fixture::for_audio(&upstream);
    let relay = fixture.start(FixedClock::at("2026-08-10T12:00:00Z")).await;
    let response = client()
        .post(relay.url("/v1/audio/transcriptions"))
        .bearer_auth(API_KEY)
        .multipart(
            reqwest::multipart::Form::new().part(
                "file",
                reqwest::multipart::Part::bytes(vec![0; 25 * 1024 * 1024])
                    .file_name("speech.webm")
                    .mime_str("audio/webm")
                    .unwrap(),
            ),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
    assert!(upstream.requests().await.is_empty());
}
