//! The operator API: on loopback for whoever can read the node's cookie, and
//! on the remote listener for whoever holds one of its tokens. Browser origins
//! are rejected unless explicitly listed by the operator.
use super::lifecycle::{self, Ending, Lifecycle};
use super::operator_config::{OperatorConfig, Precondition, Refusal};
use super::tokens::{self, Tokens};
use axum::{
    Router,
    body::{Body, to_bytes},
    extract::{Request, State},
    http::{HeaderValue, Method, StatusCode},
    response::{IntoResponse, Response},
    routing::any,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use rand_core::{OsRng, RngCore};
use serde_json::{Value, json};
use std::{
    collections::BTreeSet,
    future::Future,
    io::Write,
    path::{Path, PathBuf},
    pin::Pin,
    sync::Arc,
    time::Duration,
};
use tokio::sync::Semaphore;
pub type RpcFuture = Pin<Box<dyn Future<Output = anyhow::Result<(u16, Value)>> + Send>>;
pub type VolumeFuture = Pin<Box<dyn Future<Output = anyhow::Result<Option<Vec<u8>>>> + Send>>;
/// See `RpcBackend::volumes`.
pub type VolumesFuture = Pin<Box<dyn Future<Output = anyhow::Result<Vec<Option<Vec<u8>>>>> + Send>>;
pub trait RpcBackend: Send + Sync + 'static {
    fn request(&self, route: String, body: Value) -> RpcFuture;
    /// Independent published read; never falls back to the runtime request queue.
    fn health(&self, _route: String) -> RpcFuture {
        Box::pin(async {
            Ok((
                503,
                json!({"error":{"message":"health snapshot unavailable"}}),
            ))
        })
    }
    /// Independent Prometheus snapshot; operator listener only.
    fn metrics(&self) -> Option<String> {
        None
    }
    /// The template digest now and at each change; operator listener only.
    fn mining_events(&self) -> Option<futures_util::stream::BoxStream<'static, String>> {
        None
    }
    /// The host's settings; None where the node was not started from them.
    fn config(&self) -> Option<Arc<OperatorConfig>> {
        None
    }
    /// What ends the node; None where it cannot be asked to.
    fn lifecycle(&self) -> Option<Arc<Lifecycle>> {
        None
    }
    /// The remote listener's tokens; None where the node has no such file.
    fn tokens(&self) -> Option<Arc<Tokens>> {
        None
    }
    /// Where the node keeps its storage.
    fn storage(&self) -> Option<PathBuf> {
        None
    }
    fn remote_volume(&self, _cid: String) -> VolumeFuture {
        Box::pin(async { Ok(None) })
    }
    fn volume(&self, _cid: String) -> VolumeFuture {
        Box::pin(async { Ok(None) })
    }
    /// The archives of these held Volumes, in order, None for one not held;
    /// it ends at the first that takes them past `maximum` bytes.
    fn volumes(&self, cids: Vec<String>, _maximum: usize) -> VolumesFuture {
        Box::pin(async move { Ok(vec![None; cids.len()]) })
    }
}
/// Secret intentionally has no Debug/Serialize implementation.
pub struct Cookie {
    token: String,
    path: PathBuf,
    allowed_origins: BTreeSet<String>,
}
impl Cookie {
    pub fn create(path: &Path, allowed_origins: BTreeSet<String>) -> std::io::Result<Self> {
        if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
            std::fs::create_dir_all(parent)?;
        }
        let mut bytes = [0; 32];
        OsRng.fill_bytes(&mut bytes);
        let token = hex::encode(bytes);
        let temp = path.with_extension(format!("tmp-{}", &token[..16]));
        let result = (|| {
            let mut file = crate::private_file::create(&temp)?;
            file.write_all(format!("__cookie__:{token}").as_bytes())?;
            file.sync_all()?;
            // Windows moves no file that is open to its maker alone.
            drop(file);
            std::fs::rename(&temp, path)
        })();
        if result.is_err() {
            let _ = std::fs::remove_file(&temp);
        }
        result?;
        Ok(Self {
            token,
            path: path.to_owned(),
            allowed_origins,
        })
    }
    fn accepts(&self, value: Option<&str>) -> bool {
        let Some((kind, value)) = value.and_then(|v| v.trim_start_matches(' ').split_once(' '))
        else {
            return false;
        };
        let value = value.trim();
        let presented = if kind.eq_ignore_ascii_case("bearer") {
            format!("__cookie__:{value}").into_bytes()
        } else if kind.eq_ignore_ascii_case("basic") {
            let Ok(v) = STANDARD.decode(value) else {
                return false;
            };
            v
        } else {
            return false;
        };
        let expected = format!("__cookie__:{}", self.token);
        if presented.len() != expected.len() {
            return false;
        }
        presented
            .iter()
            .zip(expected.bytes())
            .fold(0u8, |d, (a, b)| d | (a ^ b))
            == 0
    }
}
impl Drop for Cookie {
    fn drop(&mut self) {
        if std::fs::read(&self.path).ok().as_deref()
            == Some(format!("__cookie__:{}", self.token).as_bytes())
        {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}
const LARGEST_BODY: usize = 2 << 20;
/// Who may use a listener.
#[derive(Clone)]
enum Access {
    Loopback(Arc<Cookie>),
    Remote(Arc<Tokens>, Arc<BTreeSet<String>>),
}
#[derive(Clone)]
struct ApiState {
    backend: Arc<dyn RpcBackend>,
    access: Access,
    slots: Arc<Semaphore>,
}
pub fn router(backend: Arc<dyn RpcBackend>, cookie: Arc<Cookie>) -> Router {
    listener(backend, Access::Loopback(cookie))
}
/// The same routes for other machines, each request with a token.
pub fn remote_router(
    backend: Arc<dyn RpcBackend>,
    tokens: Arc<Tokens>,
    allowed_origins: BTreeSet<String>,
) -> Router {
    listener(backend, Access::Remote(tokens, Arc::new(allowed_origins)))
}
fn listener(backend: Arc<dyn RpcBackend>, access: Access) -> Router {
    Router::new().fallback(any(dispatch)).with_state(ApiState {
        backend,
        access,
        slots: Arc::new(Semaphore::new(64)),
    })
}
pub(super) fn error(status: StatusCode, message: &str) -> Response {
    (status, axum::Json(json!({"error":{"message":message}}))).into_response()
}
async fn dispatch(State(state): State<ApiState>, request: Request) -> Response {
    let origin = request.headers().get("origin").cloned();
    let allowed_origins = match &state.access {
        Access::Loopback(cookie) => &cookie.allowed_origins,
        Access::Remote(_, origins) => origins,
    };
    if origin
        .as_ref()
        .is_some_and(|o| o.to_str().ok().is_none_or(|o| !allowed_origins.contains(o)))
    {
        return error(StatusCode::FORBIDDEN, "origin not allowed on operator RPC");
    }
    let mut response = if origin.is_some() && request.method() == Method::OPTIONS {
        let mut response = StatusCode::NO_CONTENT.into_response();
        response.headers_mut().insert(
            "access-control-allow-methods",
            HeaderValue::from_static("GET, HEAD, POST, PUT, DELETE"),
        );
        response.headers_mut().insert(
            "access-control-allow-headers",
            HeaderValue::from_static("Authorization, Content-Type, If-Match, If-None-Match"),
        );
        response
            .headers_mut()
            .insert("access-control-max-age", HeaderValue::from_static("600"));
        response
    } else {
        authorized(&state, request).await
    };
    if let Some(origin) = origin {
        response
            .headers_mut()
            .insert("access-control-allow-origin", origin);
        response
            .headers_mut()
            .insert("vary", HeaderValue::from_static("Origin"));
        response.headers_mut().insert(
            "access-control-expose-headers",
            HeaderValue::from_static("ETag"),
        );
    }
    response
}
async fn authorized(state: &ApiState, mut request: Request) -> Response {
    let path = request.uri().path().to_owned();
    let method = request.method().clone();
    let health = path == "/health" && (method == Method::GET || method == Method::HEAD);
    let remote = matches!(state.access, Access::Remote(..));
    let mut credentials = request.headers().get_all("authorization").iter();
    let credential = match (credentials.next(), credentials.next()) {
        (Some(only), None) => only.to_str().ok().map(str::to_owned),
        _ => None,
    };
    let credential = credential.as_deref();
    let mut revoked = None;
    // Who the caller is, so a client offers only what its credential may do.
    let caller = match &state.access {
        Access::Loopback(cookie) if health || cookie.accepts(credential) => {
            json!({"name":"cookie","role":"admin"})
        }
        Access::Loopback(_) => {
            return error(
                StatusCode::UNAUTHORIZED,
                "operator RPC requires the node's cookie",
            );
        }
        Access::Remote(tokens, _) => {
            let allowed = || {
                let Some(token) = credential.and_then(|value| tokens.named_by(value)) else {
                    let why = "the operator listener requires a bearer token".to_owned();
                    return Err((StatusCode::UNAUTHORIZED, why));
                };
                if !token.allows(method.as_str(), &path) {
                    let why = format!("token {} may not use {method} {path}", token.name);
                    return Err((StatusCode::FORBIDDEN, why));
                }
                Ok(token)
            };
            if let Err((status, why)) = allowed() {
                return error(status, &why);
            }
            // A body may take its time, and the token be revoked meanwhile.
            let (parts, sent) = request.into_parts();
            let bytes = match body(sent, LARGEST_BODY).await {
                Ok(bytes) => bytes,
                Err((status, why)) => return error(status, why),
            };
            request = Request::from_parts(parts, bytes.into());
            let token = match allowed() {
                Ok(token) => token,
                Err((status, why)) => return error(status, &why),
            };
            let caller = token.describe();
            revoked = Some(tokens.clone().revoked(token));
            caller
        }
    };
    if health {
        let route = request
            .uri()
            .query()
            .map_or_else(|| "/status".into(), |q| format!("/status?{q}"));
        let mut response = health_response(&state.backend, route).await;
        super::read_cache::apply(&mut response, &method, &path);
        if method == Method::HEAD {
            *response.body_mut() = Body::empty();
        }
        return response;
    }
    if path == "/mining/events"
        && method == Method::GET
        && let Some(digests) = state.backend.mining_events()
    {
        use axum::response::sse::{Event, KeepAlive, Sse};
        use futures_util::StreamExt;
        let digests = match revoked {
            Some(revoked) => digests.take_until(revoked).boxed(),
            None => digests,
        };
        let events = digests.map(|d| Ok::<_, std::convert::Infallible>(Event::default().data(d)));
        return Sse::new(events)
            .keep_alive(KeepAlive::new().text("keepalive"))
            .into_response();
    }
    if path == "/whoami" && method == Method::GET {
        return axum::Json(caller).into_response();
    }
    if path == "/tokens" || path.starts_with("/tokens/") {
        let Some(tokens) = state.backend.tokens() else {
            return error(
                StatusCode::CONFLICT,
                "no operator token file: set operatorListen and operatorTokens, then restart",
            );
        };
        return manage(tokens, &path, request).await;
    }
    if ["/stop", "/restart", "/wipe"].contains(&path.as_str()) {
        if method != Method::POST {
            return error(StatusCode::METHOD_NOT_ALLOWED, "method not allowed");
        }
        return end(&state.backend, &path);
    }
    if path == "/logs" {
        if method != Method::GET && method != Method::HEAD {
            return error(StatusCode::METHOD_NOT_ALLOWED, "method not allowed");
        }
        return logs(request.uri().query().unwrap_or_default());
    }
    if path == "/disk"
        && let Some(storage) = state.backend.storage()
    {
        if method != Method::GET && method != Method::HEAD {
            return error(StatusCode::METHOD_NOT_ALLOWED, "method not allowed");
        }
        let usage = tokio::task::spawn_blocking(move || lifecycle::disk_usage(&storage));
        return match usage.await {
            Ok(Ok(usage)) => bounded_json(StatusCode::OK, &usage, 4 << 20),
            _ => error(
                StatusCode::SERVICE_UNAVAILABLE,
                "the storage cannot be read",
            ),
        };
    }
    let config = state.backend.config();
    if path == "/config" || path == "/chains" || path.starts_with("/config/") {
        let Some(config) = config else {
            return error(
                StatusCode::CONFLICT,
                "this node was not started with --root: its configuration is the file it was given",
            );
        };
        return configuration(&config, &path, request, remote).await;
    }
    if path == "/hosted-chains"
        && let Some(config) = config
    {
        if method == Method::GET || method == Method::HEAD {
            return bounded_json(StatusCode::OK, &config.hosted().await, 4 << 20);
        }
        return error(
            StatusCode::CONFLICT,
            "the hosted chains are the configuration's: change a fragment's hostedChains",
        );
    }
    if remote && path == "/hosted-chains" && method == Method::POST {
        return error(
            StatusCode::FORBIDDEN,
            "this names files on the node's disk: it is sent beside the node",
        );
    }
    serve(&state.backend, &state.slots, request).await
}
/// A request's body, or why there is none.
async fn body(body: Body, maximum: usize) -> Result<axum::body::Bytes, (StatusCode, &'static str)> {
    let bytes = to_bytes(body, maximum);
    match tokio::time::timeout(Duration::from_secs(15), bytes).await {
        Ok(Ok(bytes)) => Ok(bytes),
        Ok(Err(_)) => Err((
            StatusCode::PAYLOAD_TOO_LARGE,
            "request body exceeds route limit",
        )),
        Err(_) => Err((StatusCode::REQUEST_TIMEOUT, "request body timed out")),
    }
}
/// The end of the node's log: `tail` lines of it, 200 unless said.
fn logs(query: &str) -> Response {
    let mut lines = 200;
    for (key, value) in query.split('&').filter_map(|pair| pair.split_once('=')) {
        match key {
            "tail" => match value.parse() {
                Ok(count) if count > 0 => lines = count,
                _ => {
                    return error(
                        StatusCode::BAD_REQUEST,
                        "tail is a positive number of lines",
                    );
                }
            },
            "file" if value != "node" => {
                return error(
                    StatusCode::NOT_FOUND,
                    "the node serves its own log only: node",
                );
            }
            _ => {}
        }
    }
    let headers = [
        ("content-type", "text/plain; charset=utf-8"),
        ("cache-control", "no-store"),
    ];
    (headers, crate::log::tail(lines)).into_response()
}
/// Lists, makes and revokes tokens.
async fn manage(tokens: Arc<Tokens>, path: &str, request: Request) -> Response {
    // A file written by hand may hold any name.
    let name = path.strip_prefix("/tokens/").map(|name| {
        let coded = format!("name={}", name.replace('+', "%2B").replace('&', "%26"));
        let decoded = form_urlencoded::parse(coded.as_bytes()).next();
        decoded.map_or_else(String::new, |(_, name)| name.into_owned())
    });
    let method = request.method().clone();
    let changed = match (name, method) {
        (None, Method::GET | Method::HEAD) => Ok(tokens.list()),
        (None, Method::POST) => {
            let bytes = match body(request.into_body(), 1 << 20).await {
                Ok(bytes) => bytes,
                Err((status, why)) => return error(status, why),
            };
            let Ok(wanted) = serde_json::from_slice(&bytes) else {
                return error(StatusCode::BAD_REQUEST, "invalid JSON");
            };
            tokens.create(&wanted)
        }
        (Some(name), Method::DELETE) => match tokens.revoke(&name) {
            Ok(true) => Ok(tokens.list()),
            Ok(false) => {
                return error(StatusCode::NOT_FOUND, &format!("no token named {name}"));
            }
            Err(refusal) => Err(refusal),
        },
        _ => return error(StatusCode::METHOD_NOT_ALLOWED, "method not allowed"),
    };
    match changed {
        Ok(value) => ([("cache-control", "no-store")], axum::Json(value)).into_response(),
        Err(tokens::Refusal::Invalid(why)) => error(StatusCode::BAD_REQUEST, &why),
        Err(tokens::Refusal::Exists(why)) => error(StatusCode::CONFLICT, &why),
        Err(tokens::Refusal::Failed(why)) => error(StatusCode::INTERNAL_SERVER_ERROR, &why),
    }
}
/// Answers a stop, a restart or a wipe, which begins once this is answered.
fn end(backend: &Arc<dyn RpcBackend>, path: &str) -> Response {
    let Some(lifecycle) = backend.lifecycle() else {
        return error(StatusCode::NOT_FOUND, "unknown route");
    };
    let accepted = |value: Value| (StatusCode::ACCEPTED, axum::Json(value)).into_response();
    if path == "/stop" {
        let _ = lifecycle.ask(Ending::Stop, || Ok(()));
        return accepted(json!({"stopping":true}));
    }
    let config = backend.config();
    let wiping = path == "/wipe";
    if wiping && config.is_none() {
        return error(
            StatusCode::CONFLICT,
            "a wipe needs a node started with --root, which keeps its identity outside its storage",
        );
    }
    if let Some(Err(why)) = config.as_ref().map(|config| config.check_restart()) {
        let why = format!("the configuration would not start the node: {why:#}");
        return error(StatusCode::CONFLICT, &why);
    }
    // Recorded with the restart that does it, or not at all.
    let asked = lifecycle.ask(Ending::Restart, || match &config {
        Some(config) if wiping => lifecycle::request_wipe(config.layout()),
        _ => Ok(()),
    });
    match asked {
        Ok(true) if wiping => accepted(json!({"restarting":true,"wiping":true})),
        Ok(true) => accepted(json!({"restarting":true})),
        Ok(false) => error(
            StatusCode::CONFLICT,
            "a stop or restart is already under way",
        ),
        Err(why) => error(StatusCode::INTERNAL_SERVER_ERROR, &why.to_string()),
    }
}
async fn configuration(
    config: &Arc<OperatorConfig>,
    path: &str,
    request: Request,
    remote: bool,
) -> Response {
    let answer = |result: Result<Value, Refusal>| match result {
        Ok(value) => bounded_json(StatusCode::OK, &value, 4 << 20),
        Err(Refusal::Invalid(why)) => error(StatusCode::BAD_REQUEST, &why),
        Err(Refusal::NotFound(why)) => error(StatusCode::NOT_FOUND, &why),
        Err(Refusal::Exists(why)) => error(StatusCode::CONFLICT, &why),
        Err(Refusal::Changed(why)) => error(StatusCode::PRECONDITION_FAILED, &why),
        Err(Refusal::Failed(why)) => error(StatusCode::INTERNAL_SERVER_ERROR, &why),
    };
    let method = request.method().clone();
    let read = method == Method::GET || method == Method::HEAD;
    if path == "/config" && read {
        return answer(Ok(config.current().await));
    }
    if path == "/chains" && method == Method::POST {
        let bytes = match body(request.into_body(), LARGEST_BODY).await {
            Ok(bytes) => bytes,
            Err((status, why)) => return error(status, why),
        };
        let Ok(chain) = crate::core::wire::decode_json_value(&bytes) else {
            return error(StatusCode::BAD_REQUEST, "invalid JSON");
        };
        return answer(config.create(chain).await);
    }
    let Some(name) = path.strip_prefix("/config/fragments/") else {
        return match path {
            "/config" | "/chains" => error(StatusCode::METHOD_NOT_ALLOWED, "method not allowed"),
            _ => error(StatusCode::NOT_FOUND, "unknown route"),
        };
    };
    let name = name.to_owned();
    if read {
        return match config.fragment(&name) {
            Ok((bytes, version)) => {
                let headers = [
                    ("content-type", "application/json"),
                    ("cache-control", "no-store"),
                    ("etag", &version),
                ];
                (headers, bytes).into_response()
            }
            Err(refusal) => answer(Err(refusal)),
        };
    }
    let headers = request.headers().clone();
    let header = |name| {
        let value = headers.get(name)?;
        Some(String::from_utf8_lossy(value.as_bytes()).into_owned())
    };
    let condition = Precondition {
        remote,
        if_match: header("if-match"),
        if_none_match: header("if-none-match"),
    };
    match method {
        Method::DELETE => answer(config.delete(name, condition).await),
        Method::PUT => match body(request.into_body(), 1 << 20).await {
            Ok(bytes) => answer(config.put(name, bytes.into(), condition).await),
            Err((status, why)) => error(status, why),
        },
        _ => error(StatusCode::METHOD_NOT_ALLOWED, "method not allowed"),
    }
}
/// Shared bounded transport, called only after the listener's authorization
/// or explicit public-route allowlist has succeeded.
pub(super) async fn serve(
    backend: &Arc<dyn RpcBackend>,
    slots: &Semaphore,
    request: Request,
) -> Response {
    serve_with_submit(backend, slots, request, None).await
}

pub(super) async fn serve_with_submit(
    backend: &Arc<dyn RpcBackend>,
    slots: &Semaphore,
    request: Request,
    public_submit: Option<bool>,
) -> Response {
    let path = request.uri().path().to_owned();
    let method = request.method().clone();
    let expected = match path.as_str() {
        "/hosted-chains" if method == Method::POST => Method::POST,
        "/status" | "/hosted-chains" | "/metrics" => Method::GET,
        path if path.starts_with("/api/")
            || path.starts_with("/accounts/")
            || path.starts_with("/transactions/") =>
        {
            Method::GET
        }
        path if path.starts_with("/fetch/") => Method::GET,
        path if path == "/volumes" || path.starts_with("/volumes/") => Method::GET,
        "/sweep" | "/child-blocks" | "/child-blocks/build" => Method::POST,
        "/child-blocks/commitment" => Method::GET,
        "/pins" if method == Method::POST => Method::POST,
        "/pins" => Method::GET,
        path if path.starts_with("/pins/") => Method::DELETE,
        path if path.starts_with("/serving-credit/") => Method::GET,
        "/serving-credit" => Method::POST,
        "/mining/templates" | "/mining/work" | "/transactions" => Method::POST,
        _ => return error(StatusCode::NOT_FOUND, "unknown route"),
    };
    if method != expected && !(expected == Method::GET && method == Method::HEAD) {
        return error(StatusCode::METHOD_NOT_ALLOWED, "method not allowed");
    }
    if request.uri().query().is_some()
        && !(path == "/status"
            || path == "/volumes"
            || path == "/child-blocks/commitment"
            || path.starts_with("/api/")
            || path.starts_with("/accounts/")
            || path.starts_with("/transactions/"))
    {
        return error(
            StatusCode::BAD_REQUEST,
            "root host does not accept route queries",
        );
    }
    let uri = request.uri().clone();
    let maximum_body = if path == "/pins" {
        LARGEST_BODY
    } else {
        1 << 20
    };
    // Read before it takes a slot: a client may be slow to send it, or never do.
    let bytes = if expected == Method::GET {
        Default::default()
    } else {
        match body(request.into_body(), maximum_body).await {
            Ok(bytes) => bytes,
            Err((status, why)) => return error(status, why),
        }
    };
    let Ok(_permit) = slots.try_acquire() else {
        return error(StatusCode::SERVICE_UNAVAILABLE, "RPC busy");
    };
    if path == "/metrics" {
        return match backend.metrics() {
            Some(text) => {
                let mut response = Response::new(if method == Method::HEAD {
                    Body::empty()
                } else {
                    Body::from(text)
                });
                response.headers_mut().insert(
                    "content-type",
                    HeaderValue::from_static(super::metrics::CONTENT_TYPE),
                );
                response
            }
            None => error(
                StatusCode::SERVICE_UNAVAILABLE,
                "metrics snapshot unavailable",
            ),
        };
    }
    if path == "/volumes" {
        let mut response = super::volume_batch::serve(backend, uri.query()).await;
        if method == Method::HEAD {
            *response.body_mut() = Body::empty();
        }
        return response;
    }
    if let Some(cid) = path.strip_prefix("/volumes/") {
        if lattice_cashew::canonical_cid(cid).is_err() {
            return error(StatusCode::BAD_REQUEST, "invalidCID");
        }
        return match tokio::time::timeout(Duration::from_secs(30), backend.volume(cid.into())).await
        {
            Ok(Ok(Some(bytes))) if bytes.len() <= 64 * 1024 * 1024 => {
                let mut response = Response::new(if method == Method::HEAD {
                    Body::empty()
                } else {
                    Body::from(bytes)
                });
                response.headers_mut().insert(
                    "content-type",
                    HeaderValue::from_static("application/vnd.lattice.volume"),
                );
                response.headers_mut().insert(
                    "cache-control",
                    HeaderValue::from_static(super::read_cache::IMMUTABLE),
                );
                response
            }
            Ok(Ok(None)) => error(StatusCode::NOT_FOUND, "notServed"),
            _ => error(StatusCode::SERVICE_UNAVAILABLE, "volume unavailable"),
        };
    }
    let backend_route = if (path == "/pins" || path == "/hosted-chains" || path == "/sweep")
        && method == Method::POST
    {
        format!("POST {path}")
    } else if method == Method::DELETE {
        format!("DELETE {path}")
    } else {
        uri.path_and_query()
            .map(|p| p.as_str())
            .unwrap_or(&path)
            .to_owned()
    };
    let body = if bytes.is_empty() {
        json!({})
    } else {
        match crate::core::wire::decode_json_value(&bytes) {
            Ok(value) => value,
            Err(_) => return error(StatusCode::BAD_REQUEST, "invalid JSON"),
        }
    };
    let result = tokio::time::timeout(
        Duration::from_secs(30),
        backend.request(backend_route, body),
    )
    .await;
    let mut response = match result {
        Ok(Ok((status, mut value))) => match StatusCode::from_u16(status) {
            Ok(status) => {
                if status.is_success()
                    && path == "/api/chain/info"
                    && let Some(accepts_submit) = public_submit
                    && let Some(info) = value.as_object_mut()
                {
                    // The public listener's opt-in controls admission; the
                    // operator backend's capability is a different surface.
                    info.insert("acceptsSubmit".into(), json!(accepts_submit));
                }
                let cap = if path.starts_with("/fetch/")
                    || matches!(
                        path.as_str(),
                        "/api/deposits" | "/api/deposit-state" | "/api/receipt-state"
                    ) {
                    96 << 20
                } else {
                    4 << 20
                };
                bounded_json(status, &value, cap)
            }
            Err(_) => error(StatusCode::INTERNAL_SERVER_ERROR, "invalid host response"),
        },
        Ok(Err(_)) => error(StatusCode::SERVICE_UNAVAILABLE, "node request failed"),
        Err(_) => error(StatusCode::GATEWAY_TIMEOUT, "node request timed out"),
    };
    super::read_cache::apply(&mut response, &method, &path);
    if method == Method::HEAD {
        *response.body_mut() = Body::empty();
    }
    response
}

pub(super) fn bounded_json(status: StatusCode, value: &Value, maximum: usize) -> Response {
    struct Limited {
        bytes: Vec<u8>,
        maximum: usize,
    }
    impl std::io::Write for Limited {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            if bytes.len() > self.maximum.saturating_sub(self.bytes.len()) {
                return Err(std::io::Error::other("response exceeds route limit"));
            }
            self.bytes.extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut output = Limited {
        bytes: Vec::new(),
        maximum,
    };
    if serde_json::to_writer(&mut output, value).is_err() {
        return error(
            StatusCode::SERVICE_UNAVAILABLE,
            "response exceeds route limit",
        );
    }
    let mut response = (status, output.bytes).into_response();
    response
        .headers_mut()
        .insert("content-type", HeaderValue::from_static("application/json"));
    response
}

/// Shared by both listeners, without the ordinary RPC semaphore or actor.
pub(super) async fn health_response(backend: &Arc<dyn RpcBackend>, route: String) -> Response {
    match tokio::time::timeout(Duration::from_secs(30), backend.health(route)).await {
        Ok(Ok((code, value))) => bounded_json(
            StatusCode::from_u16(code).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
            &value,
            4 << 20,
        ),
        _ => error(
            StatusCode::SERVICE_UNAVAILABLE,
            "health snapshot unavailable",
        ),
    }
}
