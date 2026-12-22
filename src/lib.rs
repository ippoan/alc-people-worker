//! 社員・タイムカードの Worker `alc-people` (Refs ippoan/rust-alc-api#680)。crates/people の口
//! (`router`、axum) を workers-rs (`http` / `axum` feature) に載せる。型は ippoan/alc-records-worker と同じ。
//! DB への経路 (staging = Workers VPC の先の PgBouncer、本番 = Hyperdrive) は [`db::connect`] の 1 か所で出し分ける。
//!
//! **この Worker は呼び手を認証しない。** 本番・staging とも workers.dev を開けず (`workers_dev` / `preview_urls` = false、
//! `routes` を持たない)、入口は auth-worker からの Service Binding だけ (wrangler.toml と scripts/check-exposure.sh が保証する)。

// worker 本体は wasm32 専用。native の `cargo build` / `clippy` / `test` (workspace の root で打つもの) では空の crate にして、
// crates/people だけを検査させる
#![cfg(target_arch = "wasm32")]

mod db;
mod tcp;

use std::sync::Arc;

use axum::body::Body;
use axum::http::{HeaderValue, Response, StatusCode};
use futures_util::lock::Mutex;
use people::phone_tenko::{values_router, PhoneTenko, Secret, SECRET_PATHS, VALUES_PATH};
use people::{router, AppState, LogSink};
use tower_service::Service;
use wasm_bindgen::JsValue;
use worker::js_sys::Reflect;
use worker::{
    console_error, event, Context, Date, Env, HttpRequest, Result, SecretStore,
    WorkerVersionMetadata,
};

/// 携帯で点呼の鍵の元を導く共通の秘密 (Secrets Store。auth-worker と同じ entry。本番だけの binding)
const SHARED_SECRET_BINDING: &str = "INTERNAL_SHARED_SECRET";

fn log_sink() -> LogSink {
    Arc::new(|message| console_error!("{message}"))
}

fn error_response(status: StatusCode, code: &str) -> Response<Body> {
    let mut resp = Response::new(Body::from(format!(r#"{{"error":"{code}"}}"#)));
    *resp.status_mut() = status;
    resp
}

/// どの版が応えたかを応答ヘッダーで分かるようにする。binding が取れなければ何も付けない
fn with_version(mut resp: Response<Body>, env: &Env) -> Response<Body> {
    if let Ok(meta) = env.get_binding::<WorkerVersionMetadata>("CF_VERSION_METADATA") {
        if let Ok(v) = HeaderValue::from_str(&meta.id()) {
            resp.headers_mut().insert("x-worker-version", v);
        }
        let tag = meta.tag();
        if !tag.is_empty() {
            if let Ok(v) = HeaderValue::from_str(&tag) {
                resp.headers_mut().insert("x-worker-tag", v);
            }
        }
    }
    resp
}

/// 共通の秘密の値。読めなければ理由を固定の語でログに出して `None` (口が 503 にする)
async fn shared_secret(env: &Env) -> Option<String> {
    let store = match env.secret_store(SHARED_SECRET_BINDING) {
        Ok(store) => store,
        // `Env::secret_store` は binding の JS の型の名前が `Fetcher` でないと断る (2026-12-20 から、配信し直した版では
        // 名前が違う。ippoan/alc-lineworks-worker と同じ形)。binding が在れば、名前を見ずに使う
        Err(_) => {
            let raw = Reflect::get(env, &JsValue::from_str(SHARED_SECRET_BINDING))
                .ok()
                .filter(|v| !v.is_undefined());
            let Some(raw) = raw else {
                console_error!("people: shared secret: no binding");
                return None;
            };
            SecretStore::from(raw)
        }
    };
    match store.get().await {
        Ok(Some(value)) => Some(value),
        Ok(None) => {
            console_error!("people: shared secret: no value");
            None
        }
        Err(_) => {
            console_error!("people: shared secret: get failed");
            None
        }
    }
}

/// 携帯で点呼の鍵の元 (無い・短ければ口が 503 にする) といまの時刻。要求ごとに作る。
/// 秘密を読むのは要る口 ([`SECRET_PATHS`]) だけで、ほかの口の要求では読みに行かない
async fn phone_tenko(env: &Env, path: &str) -> PhoneTenko {
    let shared = if SECRET_PATHS.contains(&path) {
        shared_secret(env).await
    } else {
        None
    };
    PhoneTenko {
        secret: Secret::new(shared),
        now_ms: Date::now().as_millis() as i64,
    }
}

#[event(fetch)]
async fn fetch(req: HttpRequest, env: Env, _ctx: Context) -> Result<Response<Body>> {
    let phone = phone_tenko(&env, req.uri().path()).await;
    // 携帯で点呼の値の口だけは DB につながない (点呼端末が数分おきに取りに来る)
    if req.uri().path() == VALUES_PATH {
        let resp = match values_router().with_state(phone).call(req).await {
            Ok(r) => r,
            Err(e) => match e {},
        };
        return Ok(with_version(resp, &env));
    }
    // ほかは全リクエストで routing の前に繋ぐ (ippoan/alc-records-worker と同じ)
    let pg = match db::connect(&env).await {
        Ok(c) => c,
        Err(db::ConnectError::NotConfigured) => {
            console_error!("people: {}", db::ConnectError::NotConfigured);
            return Ok(error_response(
                StatusCode::SERVICE_UNAVAILABLE,
                "database_not_configured",
            ));
        }
        Err(e) => {
            console_error!("people: {e}");
            return Ok(error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal_error",
            ));
        }
    };
    let state = AppState {
        pg: Arc::new(Mutex::new(pg)),
        log: log_sink(),
        phone,
    };
    let resp = match router().with_state(state).call(req).await {
        Ok(r) => r,
        Err(e) => match e {},
    };
    Ok(with_version(resp, &env))
}
