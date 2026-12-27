//! `GET /volumes?cids=a,b,...`: many held Volumes in one answer, each framed
//! `u16 root length | root | u32 archive length | archive`, big-endian.
use super::{
    api::{RpcBackend, bounded_json, error},
    read_cache,
};
use axum::{
    body::Body,
    http::{HeaderValue, StatusCode},
    response::Response,
};
use std::{collections::BTreeSet, sync::Arc, time::Duration};

const MAXIMUM_ROOTS: usize = 32;
/// One protocol frame. A single Volume over it is read by its own CID.
const MAXIMUM_BYTES: usize = 4 << 20;
const WAIT: Duration = Duration::from_secs(30);

fn unavailable() -> Response {
    error(StatusCode::SERVICE_UNAVAILABLE, "volume unavailable")
}

/// The refusal of a `chainPath` this node does not host.
pub(super) async fn refusal(
    backend: &Arc<dyn RpcBackend>,
    query: Option<&str>,
) -> Option<Response> {
    let path = query.and_then(|query| {
        form_urlencoded::parse(query.as_bytes())
            .find(|(key, _)| key == "chainPath")
            .map(|(_, path)| path.into_owned())
    })?;
    if path.split('/').any(str::is_empty) {
        return Some(error(StatusCode::NOT_FOUND, "unknown chain"));
    }
    let query = form_urlencoded::Serializer::new(String::new())
        .append_pair("chainPath", &path)
        .finish();
    let status = backend.request(format!("/status?{query}"), serde_json::json!({}));
    match tokio::time::timeout(WAIT, status).await {
        Ok(Ok((200, _))) => None,
        Ok(Ok((code, value))) => Some(bounded_json(
            StatusCode::from_u16(code).unwrap_or(StatusCode::SERVICE_UNAVAILABLE),
            &value,
            4 << 20,
        )),
        _ => Some(unavailable()),
    }
}

/// Only what this node holds, in the order asked for. A root it does not hold
/// is left out; the first that does not fit ends the answer.
pub(super) async fn serve(backend: &Arc<dyn RpcBackend>, query: Option<&str>) -> Response {
    let Some(list) = query.and_then(|query| {
        form_urlencoded::parse(query.as_bytes())
            .find(|(key, _)| key == "cids")
            .map(|(_, list)| list.into_owned())
    }) else {
        return error(StatusCode::BAD_REQUEST, "missing cids");
    };
    let roots: Vec<_> = list.split(',').collect();
    if roots.len() > MAXIMUM_ROOTS
        || roots
            .iter()
            .any(|cid| lattice_cashew::canonical_cid(cid).map_or(true, |own| own != *cid))
    {
        return error(StatusCode::BAD_REQUEST, "invalidCID");
    }
    if let Some(refusal) = refusal(backend, query).await {
        return refusal;
    }
    let mut seen = BTreeSet::new();
    let roots: Vec<String> = roots
        .into_iter()
        .filter(|root| seen.insert(*root))
        .map(str::to_owned)
        .collect();
    let read = backend.volumes(roots.clone(), MAXIMUM_BYTES);
    let Ok(Ok(archives)) = tokio::time::timeout(WAIT, read).await else {
        return unavailable();
    };
    let mut complete = archives.len() == roots.len();
    let mut body = Vec::new();
    for (root, archive) in roots.iter().zip(archives) {
        let Some(archive) = archive else {
            complete = false;
            continue;
        };
        if body.len() + 6 + root.len() + archive.len() > MAXIMUM_BYTES {
            complete = false;
            break;
        }
        body.extend_from_slice(&(root.len() as u16).to_be_bytes());
        body.extend_from_slice(root.as_bytes());
        body.extend_from_slice(&(archive.len() as u32).to_be_bytes());
        body.extend_from_slice(&archive);
    }
    let mut response = Response::new(Body::from(body));
    let headers = response.headers_mut();
    headers.insert(
        "content-type",
        HeaderValue::from_static("application/vnd.lattice.volumes"),
    );
    // One left out may be held later.
    headers.insert(
        "cache-control",
        HeaderValue::from_static(if complete {
            read_cache::IMMUTABLE
        } else {
            read_cache::STATUS
        }),
    );
    response
}
