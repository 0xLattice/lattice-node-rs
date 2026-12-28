//! The credentials of the remote operator listener: named bearer tokens, each
//! with a role or a list of the routes it may use. The file holds each
//! token's SHA-256 and never the token. Its format and route names are the
//! Swift node's.
use crate::config::write_private;
use anyhow::{Context, Result, bail, ensure};
use rand_core::{OsRng, RngCore};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeSet,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

/// Where a route names a path parameter in braces. A path none of these
/// describes is its own route, and so are the first of them.
const PATTERNS: [&str; 13] = [
    "/api/block/latest",
    "/api/block/{id}",
    "/api/block/{id}/transactions",
    "/api/block/{id}/children",
    "/api/transaction/{cid}",
    "/api/state/account/{addr}",
    "/accounts/{owner}",
    "/transactions/{cid}",
    "/volumes/{cid}",
    "/fetch/{cid}",
    "/pins/{cid}",
    "/serving-credit/{peer}",
    "/config/fragments/{name}",
];
fn pattern(path: &str) -> &str {
    let describes = |pattern: &&&str| {
        pattern.split('/').count() == path.split('/').count()
            && pattern
                .split('/')
                .zip(path.split('/'))
                .all(|(part, given)| part == given || (part.starts_with('{') && !given.is_empty()))
    };
    PATTERNS.iter().find(describes).copied().unwrap_or(path)
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct Token {
    pub name: String,
    sha256: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    role: Option<Role>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    routes: Option<Vec<String>>,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
enum Role {
    Admin,
    Read,
}
impl Token {
    /// Whether this token may send `method` to `path`. Only an admin manages
    /// tokens, whatever a list names.
    pub fn allows(&self, method: &str, path: &str) -> bool {
        if self.role == Some(Role::Admin) {
            return true;
        }
        if path.starts_with("/tokens") {
            return false;
        }
        if method == "GET" && path == "/whoami" {
            return true;
        }
        if self.role == Some(Role::Read) {
            return method == "GET" || method == "HEAD";
        }
        self.routes.iter().flatten().any(|route| {
            route.split_once(' ').is_some_and(|(allowed, route)| {
                allowed.eq_ignore_ascii_case(method) && (route == pattern(path) || route == path)
            })
        })
    }
    /// The token without its hash.
    pub fn describe(&self) -> Value {
        let mut value = json!({"name": self.name});
        if let Some(role) = self.role {
            value["role"] = json!(role);
        }
        if let Some(routes) = &self.routes {
            value["routes"] = json!(routes);
        }
        value
    }
    fn check(&self) -> Result<()> {
        ensure!(
            !self.name.is_empty() && !self.name.contains('/'),
            "a token's name must be nonempty and have no /"
        );
        ensure!(
            hex::decode(&self.sha256).is_ok_and(|hash| hash.len() == 32),
            "{}: sha256 must be 64 hexadecimal characters",
            self.name
        );
        ensure!(
            self.role.is_some() != self.routes.is_some(),
            "{}: give a role (admin or read) or routes, not both",
            self.name
        );
        for route in self.routes.iter().flatten() {
            ensure!(
                route.split_once(' ').is_some_and(|(method, path)| {
                    !method.is_empty() && path.starts_with('/') && !path.contains(' ')
                }),
                "{}: route \"{route}\" is not METHOD /path",
                self.name
            );
        }
        Ok(())
    }
}
fn hash(token: &str) -> String {
    hex::encode(Sha256::digest(token))
}

/// Why a request changed no token.
#[derive(Debug)]
pub enum Refusal {
    Invalid(String),
    Exists(String),
    Failed(String),
}
/// The token file, changed through the API. A change is on disk before it
/// applies, from the next request on.
pub struct Tokens {
    file: PathBuf,
    tokens: Mutex<Vec<Token>>,
    changes: tokio::sync::watch::Sender<()>,
}
impl Tokens {
    /// The tokens `file` lists; none where there is no file yet.
    pub fn load(file: &Path) -> Result<Self> {
        let read = || -> Result<Vec<Token>> {
            let bytes = match std::fs::read(file) {
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(vec![]),
                read => read?,
            };
            // Not what it found there: that may be a token itself.
            let tokens: Vec<Token> = serde_json::from_slice(&bytes).map_err(|error| {
                let (line, column) = (error.line(), error.column());
                anyhow::anyhow!("not a list of tokens at line {line} column {column}")
            })?;
            let (mut names, mut hashes) = (BTreeSet::new(), BTreeSet::new());
            for token in &tokens {
                token.check()?;
                if !names.insert(&token.name) || !hashes.insert(token.sha256.to_lowercase()) {
                    bail!("{} is listed twice", token.name);
                }
            }
            Ok(tokens)
        };
        let tokens = read().with_context(|| format!("operator tokens {}", file.display()))?;
        Ok(Self {
            file: file.to_owned(),
            tokens: Mutex::new(tokens),
            changes: Default::default(),
        })
    }
    /// Waits until `token` is no longer one of these.
    pub async fn revoked(self: Arc<Self>, token: Token) {
        let mut changes = self.changes.subscribe();
        while self.tokens.lock().unwrap().contains(&token) {
            let _ = changes.changed().await;
        }
    }
    /// The token an `Authorization: Bearer <token>` value names.
    pub fn named_by(&self, authorization: &str) -> Option<Token> {
        let (kind, token) = authorization.trim_start().split_once(' ')?;
        let hash = kind
            .eq_ignore_ascii_case("bearer")
            .then(|| hash(token.trim()))?;
        let tokens = self.tokens.lock().unwrap();
        tokens
            .iter()
            .find(|token| token.sha256.eq_ignore_ascii_case(&hash))
            .cloned()
    }
    pub fn list(&self) -> Value {
        let tokens = self.tokens.lock().unwrap();
        json!({"tokens": tokens.iter().map(Token::describe).collect::<Vec<_>>()})
    }
    /// Makes a token. The answer is the only place its secret is ever in.
    pub fn create(&self, request: &Value) -> Result<Value, Refusal> {
        #[derive(Deserialize)]
        struct Request {
            name: String,
            role: Option<Role>,
            routes: Option<Vec<String>>,
        }
        let invalid = |why: String| Refusal::Invalid(why);
        let Request { name, role, routes } =
            Request::deserialize(request).map_err(|error| invalid(error.to_string()))?;
        // One a URL carries as it is.
        if !name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"._-".contains(&byte))
            || [".", ".."].contains(&name.as_str())
        {
            return Err(invalid(
                "a token's name is letters, digits, '.', '_' and '-', and not dots alone".into(),
            ));
        }
        let mut secret = [0; 32];
        OsRng.fill_bytes(&mut secret);
        let secret = hex::encode(secret);
        let token = Token {
            name,
            sha256: hash(&secret),
            role,
            routes,
        };
        token.check().map_err(|error| invalid(error.to_string()))?;
        let mut tokens = self.tokens.lock().unwrap();
        if tokens.iter().any(|held| held.name == token.name) {
            return Err(Refusal::Exists(format!(
                "a token named {} exists; revoke it first",
                token.name
            )));
        }
        let answer = json!({"name": token.name, "token": secret});
        let mut next = tokens.clone();
        next.push(token);
        self.save(&mut tokens, next)?;
        Ok(answer)
    }
    /// Revokes a token; false where there is none of that name.
    pub fn revoke(&self, name: &str) -> Result<bool, Refusal> {
        let mut tokens = self.tokens.lock().unwrap();
        let mut next = tokens.clone();
        next.retain(|token| token.name != name);
        if next.len() == tokens.len() {
            return Ok(false);
        }
        self.save(&mut tokens, next)?;
        Ok(true)
    }
    fn save(&self, tokens: &mut Vec<Token>, next: Vec<Token>) -> Result<(), Refusal> {
        serde_json::to_vec_pretty(&next)
            .map_err(std::io::Error::from)
            .and_then(|bytes| write_private(&self.file, &bytes))
            .map_err(|error| Refusal::Failed(format!("{}: {error}", self.file.display())))?;
        *tokens = next;
        self.changes.send_replace(());
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn token(limits: Value) -> Token {
        let mut value = json!({"name":"t","sha256":"0".repeat(64)});
        for (key, limit) in limits.as_object().unwrap() {
            value[key] = limit.clone();
        }
        serde_json::from_value(value).unwrap()
    }
    #[test]
    fn a_token_reaches_what_it_names_and_nothing_else() {
        let read = token(json!({"role":"read"}));
        assert!(read.allows("GET", "/config") && read.allows("HEAD", "/metrics"));
        assert!(!read.allows("POST", "/stop") && !read.allows("GET", "/tokens"));

        let one = token(json!({"routes":["put /config/fragments/market","GET /tokens"]}));
        assert!(one.allows("PUT", "/config/fragments/market"));
        assert!(!one.allows("PUT", "/config/fragments/other"));
        assert!(!one.allows("GET", "/config/fragments/market"));
        assert!(!one.allows("GET", "/tokens"), "only an admin's");
        assert!(one.allows("GET", "/whoami"));

        let any =
            token(json!({"routes":["GET /api/block/{id}","DELETE /config/fragments/{name}"]}));
        assert!(any.allows("GET", "/api/block/7") && any.allows("DELETE", "/config/fragments/a"));
        for (method, path) in [
            ("GET", "/api/block/latest"),
            ("GET", "/api/block/7/children"),
            ("GET", "/api/block/"),
            ("DELETE", "/config/fragments/a/b"),
            ("DELETE", "/tokens/a"),
        ] {
            assert!(!any.allows(method, path), "{method} {path}");
        }
        let admin = token(json!({"role":"admin"}));
        assert!(admin.allows("DELETE", "/tokens/a"));
    }
}
