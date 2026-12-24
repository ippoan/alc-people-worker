//! 携帯で点呼の登録と検算 (Refs ippoan/alc-app#1237。値・鍵・署名の作りは [`crate::phone_tenko`])。
//!
//! | 口 | 呼び手 |
//! |---|---|
//! | `POST /employee-phones/register-codes` | 管理者か、キオスクの鍵 ([`require_admin_or_kiosk`])。携帯へ渡す 1 回限りのコード (10 分) |
//! | `GET /employee-phones?employee_id=` | 管理者だけ。読み終えた (登録済みの) 携帯だけ |
//! | `GET /employee-phones/overview` | 管理者か、運行管理者席の鍵 ([`require_admin_or_seat`])。在籍の人の登録済みの携帯の全部を、持ち主の名前とアプリの状態つきで (見るだけ) |
//! | `DELETE /employee-phones/{id}` | 管理者だけ。行そのものを消す (204、無ければ 404) |
//! | `POST /employee-phones/claim` | **会社なし** ([`public_router`])。コードだけで会社が決まり、携帯の鍵を返す |
//! | `POST /employee-phones/unregister` | **会社なし**。携帯の鍵の署名を確かめた後だけ消す (行がもう無くても 204) |
//! | `POST /employee-phones/support` | **会社なし**。携帯の鍵の署名が合い、登録済みで持ち主が在籍なら 200 と持ち主の名前。auth-worker がサポートの鍵を出す前に聞く (外の proxy の表には載せない) |
//! | `POST /employee-phones/status` | **会社なし**。携帯の鍵の署名が合い、登録済みで持ち主が在籍なら、アプリの状態 ([`AppStatus`]) を上書きして 204 (外の proxy の表には載せない) |
//! | `POST /phone-tenko/verify` | 点呼端末。通った答えだけに社員と、開いた後の状態 (`status`) を返す。落ちた答えは件数も理由も返さない。`card_id` を添えたら、通った携帯の中のカード (交通系 IC) として覚える |
//!
//! - 検算は毎回 DB から読む。携帯の一覧も導いた鍵も要求をまたいで持たない (削除の直後から名前が返らない)
//! - 鍵の元 (共通の秘密から導く。[`crate::phone_tenko::Secret`]) が無ければ 503。claim はコードを使い切る前に確かめる
//! - 携帯の中のカードは登録の行に印 (SHA-256) だけを持つ。登録を消すと一緒に消え、普通のカードに戻る。
//!   使うのはカードの照会 (`timecard::lookup_handler`) で、**台帳に無いと分かった後だけ** ([`is_companion_card`])
//! - エラーの本文は空。DB の失敗だけを固定の語でログに出す

use alc_core_wasm::TenantId;
use alc_worker_db::{PgClient, TxOutput};
use axum::extract::rejection::{JsonRejection, PathRejection, QueryRejection};
use axum::extract::{DefaultBodyLimit, Path, Query, Request, State};
use axum::http::{HeaderMap, StatusCode};
use axum::middleware::{self, Next};
use axum::response::Response;
use axum::routing::{delete, get, post};
use axum::{Extension, Json, Router};
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use base64::Engine;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio_postgres::types::Type;
use tokio_postgres::Error;
use uuid::Uuid;

use crate::phone_tenko::{match_answers, to_hex, Answer};
use crate::timecard::normalize_card_id;
use crate::AppState;

/// 1 回の検算で受ける答えの数の上限
pub const MAX_ANSWERS: usize = 100;
/// 機種名の長さの上限 (文字。DB の CHECK と同じ)
const MAX_LABEL_LEN: usize = 64;
/// 会社なしの口の本文の上限 (バイト)
const PUBLIC_BODY_LIMIT: usize = 4096;

pub mod sql {
    /// 在籍 (`e` = employees): 削除されておらず、退職日の当日まで (JST)。
    /// 画面の `web/app/utils/employee-in-service.ts` と同じ規則
    const IN_SERVICE: &str = "e.deleted_at IS NULL \
         AND (e.retire_date IS NULL OR e.retire_date >= (now() AT TIME ZONE 'Asia/Tokyo')::date)";

    /// 在籍の社員にだけコードを出す (居なければ 0 行)
    pub const INSERT_CODE: &str = const_format::concatcp!(
        "INSERT INTO alc_api.employee_phones (tenant_id, employee_id, code_hash, code_expires_at) \
         SELECT e.tenant_id, e.id, $3, now() + interval '10 minutes' FROM alc_api.employees e \
         WHERE e.tenant_id = $1 AND e.id = $2 AND ",
        IN_SERVICE,
        " RETURNING code_expires_at"
    );

    pub const LIST: &str = "SELECT id, label, registered_at, app_status, app_status_at FROM alc_api.employee_phones \
         WHERE tenant_id = $1 AND employee_id = $2 AND registered_at IS NOT NULL ORDER BY registered_at, id";

    pub const OVERVIEW: &str = const_format::concatcp!(
        "SELECT p.id, p.label, p.registered_at, p.app_status, p.app_status_at, e.name \
         FROM alc_api.employee_phones p \
         JOIN alc_api.employees e ON e.tenant_id = p.tenant_id AND e.id = p.employee_id \
         WHERE p.tenant_id = $1 AND p.registered_at IS NOT NULL AND ",
        IN_SERVICE,
        " ORDER BY e.name, p.registered_at, p.id"
    );

    pub const DELETE: &str = "DELETE FROM alc_api.employee_phones WHERE tenant_id = $1 AND id = $2";

    /// コードを使い切る (alc-migrations 292 の SECURITY DEFINER の関数。無い・使用済み・期限切れは 0 行)
    pub const CLAIM: &str = "SELECT tenant_id, phone_id FROM alc_api.employee_phone_claim($1, $2)";

    /// 検算で当てる携帯: 登録済みで、持ち主が在籍
    pub const VERIFY_PHONES: &str = const_format::concatcp!(
        "SELECT p.id, e.id, e.name, e.nfc_id FROM alc_api.employee_phones p \
         JOIN alc_api.employees e ON e.tenant_id = p.tenant_id AND e.id = p.employee_id \
         WHERE p.tenant_id = $1 AND p.registered_at IS NOT NULL AND ",
        IN_SERVICE,
        " ORDER BY p.id"
    );

    /// 登録済みで、持ち主が在籍の携帯の、持ち主の名前 (違えば 0 行)
    pub const ACTIVE_PHONE: &str = const_format::concatcp!(
        "SELECT e.name FROM alc_api.employee_phones p \
         JOIN alc_api.employees e ON e.tenant_id = p.tenant_id AND e.id = p.employee_id \
         WHERE p.tenant_id = $1 AND p.id = $2 AND p.registered_at IS NOT NULL AND ",
        IN_SERVICE
    );

    /// アプリの状態を上書きする (登録が無い・持ち主が在籍でなければ 0 行)
    pub const SAVE_STATUS: &str = const_format::concatcp!(
        "UPDATE alc_api.employee_phones p SET app_status = $3, app_status_at = now() \
         FROM alc_api.employees e WHERE e.tenant_id = p.tenant_id AND e.id = p.employee_id \
         AND p.tenant_id = $1 AND p.id = $2 AND p.registered_at IS NOT NULL AND ",
        IN_SERVICE
    );

    /// 携帯の中のカードを覚える ($2 = 携帯、$3 = 印、$4 = 正規化した番号)。ほかの携帯に付いた同じ印は外す
    /// (登録し直した携帯の古い行が残っていても、いまの登録を消せば普通のカードに戻る)。
    /// 台帳のカード・免許証には付けない
    pub const REMEMBER_CARD: &str = "UPDATE alc_api.employee_phones \
         SET companion_card_hash = CASE WHEN id = $2 THEN $3 END \
         WHERE tenant_id = $1 AND (id = $2 OR companion_card_hash = $3) \
         AND NOT EXISTS (SELECT 1 FROM alc_api.timecard_cards c WHERE c.tenant_id = $1 AND c.card_id = $4) \
         AND NOT EXISTS (SELECT 1 FROM alc_api.employees n WHERE n.tenant_id = $1 AND n.nfc_id = $4)";

    /// 登録済みで、持ち主が在籍の携帯の中のカードか (違えば 0 行)
    pub const COMPANION_CARD: &str = const_format::concatcp!(
        "SELECT p.id FROM alc_api.employee_phones p \
         JOIN alc_api.employees e ON e.tenant_id = p.tenant_id AND e.id = p.employee_id \
         WHERE p.tenant_id = $1 AND p.companion_card_hash = $2 AND p.registered_at IS NOT NULL AND ",
        IN_SERVICE,
        " LIMIT 1"
    );
}

#[derive(Deserialize)]
struct EmployeeRef {
    employee_id: Uuid,
}

#[derive(Serialize)]
struct RegisterCode {
    code: String,
    expires_at: DateTime<Utc>,
}

#[derive(Serialize)]
struct Phone {
    id: Uuid,
    label: Option<String>,
    registered_at: Option<DateTime<Utc>>,
    /// アプリを開いたときに携帯が知らせた状態 (まだなら null)。自己申告なので、見せるだけで判断には使わない
    status: Option<serde_json::Value>,
    status_at: Option<DateTime<Utc>>,
}

/// 全員分の一覧の 1 行
#[derive(Serialize)]
struct OwnedPhone {
    employee_name: String,
    #[serde(flatten)]
    phone: Phone,
}

#[derive(Deserialize)]
struct Claim {
    code: String,
    label: String,
}

/// 携帯の持ち主
#[derive(Serialize)]
struct Owner {
    name: String,
}

#[derive(Serialize)]
struct Claimed {
    tenant_id: Uuid,
    phone_id: Uuid,
    key: String,
}

#[derive(Deserialize)]
struct Unregister {
    tenant_id: Uuid,
    phone_id: Uuid,
    mac: String,
}

#[derive(Deserialize)]
struct Support {
    tenant_id: Uuid,
    phone_id: Uuid,
    /// 署名した時刻 (unix 秒)
    at: i64,
    mac: String,
}

/// アプリの状態。ここに在る項目だけを保存する
#[derive(Deserialize, Serialize)]
struct AppStatus {
    /// アプリの版と、Android の版
    app: String,
    android: String,
    /// ユーザー補助がオン (サポートで管理者が操作できる)
    can_control: bool,
    notifications: bool,
    /// NFC がオンか。無い機種は null
    nfc: Option<bool>,
    /// 「付近のデバイス」の許可。要らない Android では null
    nearby: Option<bool>,
}

#[derive(Deserialize)]
struct StatusReport {
    #[serde(flatten)]
    proof: Support,
    status: AppStatus,
}

#[derive(Deserialize)]
struct Verify {
    answers: Vec<Answer>,
    /// 携帯と一緒に読めた、台帳に無いカード。答えが 1 つだけ通ったときに覚える
    card_id: Option<String>,
}

#[derive(Serialize)]
struct Verified {
    index: usize,
    employee_id: Uuid,
    name: String,
    nfc_id: Option<String>,
    handle: String,
    /// 開いた後の状態 (bit7 = 画面オン、bit0〜6 = 電池 %)
    status: u8,
}

#[derive(Serialize)]
struct VerifyResults {
    results: Vec<Verified>,
}

struct VerifyPhone {
    id: Uuid,
    employee_id: Uuid,
    name: String,
    nfc_id: Option<String>,
}

/// tenant_tx から持ち出す値 (`TxOutput` は外の型に付けられないので包む)
struct Out<T>(T);
impl<T: Send + 'static> TxOutput for Out<T> {}

async fn insert_code(
    pg: &mut PgClient,
    tenant_id: Uuid,
    employee_id: Uuid,
    code_hash: String,
) -> Result<Option<DateTime<Utc>>, Error> {
    let out = pg
        .tenant_tx(tenant_id, move |tx| {
            Box::pin(async move {
                let row = tx
                    .query_typed_opt(
                        sql::INSERT_CODE,
                        &[
                            (&tenant_id, Type::UUID),
                            (&employee_id, Type::UUID),
                            (&code_hash, Type::TEXT),
                        ],
                    )
                    .await?;
                Ok(Out(row.map(|r| r.get(0))))
            })
        })
        .await?;
    Ok(out.0)
}

async fn list_phones(
    pg: &mut PgClient,
    tenant_id: Uuid,
    employee_id: Uuid,
) -> Result<Vec<Phone>, Error> {
    let out = pg
        .tenant_tx(tenant_id, move |tx| {
            Box::pin(async move {
                let params = [
                    (&tenant_id as _, Type::UUID),
                    (&employee_id as _, Type::UUID),
                ];
                let rows = tx.query_typed(sql::LIST, &params).await?;
                Ok(Out(rows.iter().map(Phone::from_row).collect()))
            })
        })
        .await?;
    Ok(out.0)
}

impl Phone {
    /// [`sql::LIST`] と [`sql::OVERVIEW`] の初めの 5 列
    fn from_row(r: &tokio_postgres::Row) -> Self {
        Phone {
            id: r.get(0),
            label: r.get(1),
            registered_at: r.get(2),
            status: r.get(3),
            status_at: r.get(4),
        }
    }
}

async fn all_phones(pg: &mut PgClient, tenant_id: Uuid) -> Result<Vec<OwnedPhone>, Error> {
    let out = pg
        .tenant_tx(tenant_id, move |tx| {
            Box::pin(async move {
                let params = [(&tenant_id as _, Type::UUID)];
                let rows = tx.query_typed(sql::OVERVIEW, &params).await?;
                let owned = |r: &tokio_postgres::Row| OwnedPhone {
                    employee_name: r.get(5),
                    phone: Phone::from_row(r),
                };
                Ok(Out(rows.iter().map(owned).collect()))
            })
        })
        .await?;
    Ok(out.0)
}

/// 消した行が在ったか
async fn delete_phone(pg: &mut PgClient, tenant_id: Uuid, id: Uuid) -> Result<bool, Error> {
    pg.tenant_tx(tenant_id, move |tx| {
        Box::pin(async move {
            let params = [(&tenant_id as _, Type::UUID), (&id as _, Type::UUID)];
            Ok(tx.execute_typed(sql::DELETE, &params).await? > 0)
        })
    })
    .await
}

/// 登録済みで、持ち主が在籍の携帯の、持ち主の名前
async fn owner_name(pg: &mut PgClient, tenant_id: Uuid, id: Uuid) -> Result<Option<String>, Error> {
    let out = pg
        .tenant_tx(tenant_id, move |tx| {
            Box::pin(async move {
                let params = [(&tenant_id as _, Type::UUID), (&id as _, Type::UUID)];
                let row = tx.query_typed_opt(sql::ACTIVE_PHONE, &params).await?;
                Ok(Out(row.map(|r| r.get(0))))
            })
        })
        .await?;
    Ok(out.0)
}

/// アプリの状態を上書きする。保存できたか
async fn save_status(
    pg: &mut PgClient,
    tenant_id: Uuid,
    id: Uuid,
    status: serde_json::Value,
) -> Result<bool, Error> {
    pg.tenant_tx(tenant_id, move |tx| {
        Box::pin(async move {
            let params = [
                (&tenant_id as _, Type::UUID),
                (&id as _, Type::UUID),
                (&status as _, Type::JSONB),
            ];
            Ok(tx.execute_typed(sql::SAVE_STATUS, &params).await? > 0)
        })
    })
    .await
}

/// 会社はコードから決まるので、transaction の tenant は nil (どの会社の行も RLS で見えない)
async fn claim_code(
    pg: &mut PgClient,
    code_hash: String,
    label: String,
) -> Result<Option<(Uuid, Uuid)>, Error> {
    let out = pg
        .tenant_tx(Uuid::nil(), move |tx| {
            Box::pin(async move {
                let params = [(&code_hash as _, Type::TEXT), (&label as _, Type::TEXT)];
                let row = tx.query_typed_opt(sql::CLAIM, &params).await?;
                Ok(Out(row.map(|r| (r.get(0), r.get(1)))))
            })
        })
        .await?;
    Ok(out.0)
}

async fn verify_phones(pg: &mut PgClient, tenant_id: Uuid) -> Result<Vec<VerifyPhone>, Error> {
    let out = pg
        .tenant_tx(tenant_id, move |tx| {
            Box::pin(async move {
                let params = [(&tenant_id as _, Type::UUID)];
                let rows = tx.query_typed(sql::VERIFY_PHONES, &params).await?;
                let phone = |r: &tokio_postgres::Row| VerifyPhone {
                    id: r.get(0),
                    employee_id: r.get(1),
                    name: r.get(2),
                    nfc_id: r.get(3),
                };
                Ok(Out(rows.iter().map(phone).collect()))
            })
        })
        .await?;
    Ok(out.0)
}

/// カードの印。`card_id` は正規化済み ([`normalize_card_id`])
fn card_hash(tenant_id: Uuid, card_id: &str) -> String {
    to_hex(&Sha256::digest(format!("{tenant_id}{card_id}")))
}

async fn remember_card(
    pg: &mut PgClient,
    tenant_id: Uuid,
    phone_id: Uuid,
    card_id: String,
) -> Result<(), Error> {
    let hash = card_hash(tenant_id, &card_id);
    pg.tenant_tx(tenant_id, move |tx| {
        Box::pin(async move {
            let params = [
                (&tenant_id as _, Type::UUID),
                (&phone_id as _, Type::UUID),
                (&hash as _, Type::TEXT),
                (&card_id as _, Type::TEXT),
            ];
            tx.execute_typed(sql::REMEMBER_CARD, &params).await?;
            Ok(())
        })
    })
    .await
}

/// 登録済みの携帯の中のカードか。★ 先に台帳を見て、無いと分かったカードにだけ使う (読むだけ)
pub async fn is_companion_card(
    pg: &mut PgClient,
    tenant_id: Uuid,
    card_id: &str,
) -> Result<bool, Error> {
    let hash = card_hash(tenant_id, &normalize_card_id(card_id));
    pg.tenant_tx(tenant_id, move |tx| {
        Box::pin(async move {
            let params = [(&tenant_id as _, Type::UUID), (&hash as _, Type::TEXT)];
            Ok(tx
                .query_typed_opt(sql::COMPANION_CARD, &params)
                .await?
                .is_some())
        })
    })
    .await
}

/// DB に置くのはコードの SHA-256 だけ
fn code_hash(code: &str) -> String {
    to_hex(&Sha256::digest(code.as_bytes()))
}

async fn register_code(
    State(state): State<AppState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    body: Result<Json<EmployeeRef>, JsonRejection>,
) -> Result<Json<RegisterCode>, StatusCode> {
    // 鍵の元が無ければ、読んでも登録できない QR を出さない
    state.phone.secret()?;
    let Json(body) = body.map_err(|_| StatusCode::BAD_REQUEST)?;
    let mut random = [0u8; 32];
    getrandom::fill(&mut random).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let code = URL_SAFE_NO_PAD.encode(random);
    let mut pg = state.pg.lock().await;
    let expires_at = insert_code(&mut pg, tenant_id, body.employee_id, code_hash(&code))
        .await
        .map_err(|e| state.db_fail("phone register-code", &e))?
        .ok_or(StatusCode::NOT_FOUND)?;
    Ok(Json(RegisterCode { code, expires_at }))
}

async fn list(
    State(state): State<AppState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    query: Result<Query<EmployeeRef>, QueryRejection>,
) -> Result<Json<Vec<Phone>>, StatusCode> {
    let Query(query) = query.map_err(|_| StatusCode::BAD_REQUEST)?;
    let mut pg = state.pg.lock().await;
    list_phones(&mut pg, tenant_id, query.employee_id)
        .await
        .map(Json)
        .map_err(|e| state.db_fail("phone list", &e))
}

async fn overview(
    State(state): State<AppState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
) -> Result<Json<Vec<OwnedPhone>>, StatusCode> {
    let mut pg = state.pg.lock().await;
    all_phones(&mut pg, tenant_id)
        .await
        .map(Json)
        .map_err(|e| state.db_fail("phone overview", &e))
}

async fn remove(
    State(state): State<AppState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    id: Result<Path<Uuid>, PathRejection>,
) -> Result<StatusCode, StatusCode> {
    let Path(id) = id.map_err(|_| StatusCode::BAD_REQUEST)?;
    let mut pg = state.pg.lock().await;
    let deleted = delete_phone(&mut pg, tenant_id, id)
        .await
        .map_err(|e| state.db_fail("phone delete", &e))?;
    deleted
        .then_some(StatusCode::NO_CONTENT)
        .ok_or(StatusCode::NOT_FOUND)
}

/// 機種名: 前後の空白を除いて 1〜64 文字、制御文字なし (外れると DB がエラーにする)
fn valid_label(label: &str) -> Option<String> {
    let label = label.trim();
    let ok = (1..=MAX_LABEL_LEN).contains(&label.chars().count())
        && !label.chars().any(char::is_control);
    ok.then(|| label.to_owned())
}

async fn claim(
    State(state): State<AppState>,
    body: Result<Json<Claim>, JsonRejection>,
) -> Result<Json<Claimed>, StatusCode> {
    // コードを使い切る前に確かめる
    let secret = state.phone.secret()?;
    let Json(body) = body.map_err(|_| StatusCode::BAD_REQUEST)?;
    let label = valid_label(&body.label).ok_or(StatusCode::BAD_REQUEST)?;
    let mut pg = state.pg.lock().await;
    let (tenant_id, phone_id) = claim_code(&mut pg, code_hash(&body.code), label)
        .await
        .map_err(|e| state.db_fail("phone claim", &e))?
        .ok_or(StatusCode::NOT_FOUND)?;
    Ok(Json(Claimed {
        tenant_id,
        phone_id,
        key: STANDARD.encode(secret.phone_key(tenant_id, phone_id).0),
    }))
}

async fn unregister(
    State(state): State<AppState>,
    body: Result<Json<Unregister>, JsonRejection>,
) -> Result<StatusCode, StatusCode> {
    let secret = state.phone.secret()?;
    let Json(body) = body.map_err(|_| StatusCode::BAD_REQUEST)?;
    let mac = STANDARD
        .decode(&body.mac)
        .map_err(|_| StatusCode::BAD_REQUEST)?;
    let (tenant_id, phone_id) = (body.tenant_id, body.phone_id);
    // 署名が通るまで DB に触れない
    if !secret
        .phone_key(tenant_id, phone_id)
        .verify_unregister(tenant_id, phone_id, &mac)
    {
        return Err(StatusCode::FORBIDDEN);
    }
    let mut pg = state.pg.lock().await;
    // 管理者が先に消していても成功 (携帯はこれを受けてから自分の鍵を消す)
    delete_phone(&mut pg, tenant_id, phone_id)
        .await
        .map_err(|e| state.db_fail("phone unregister", &e))?;
    Ok(StatusCode::NO_CONTENT)
}

async fn support(
    State(state): State<AppState>,
    body: Result<Json<Support>, JsonRejection>,
) -> Result<Json<Owner>, StatusCode> {
    let secret = state.phone.secret()?;
    let Json(body) = body.map_err(|_| StatusCode::BAD_REQUEST)?;
    let mac = STANDARD
        .decode(&body.mac)
        .map_err(|_| StatusCode::BAD_REQUEST)?;
    let (tenant_id, phone_id) = (body.tenant_id, body.phone_id);
    // 署名が通るまで DB に触れない
    if !state.phone.is_recent(body.at)
        || !secret
            .phone_key(tenant_id, phone_id)
            .verify_support(tenant_id, phone_id, body.at, &mac)
    {
        return Err(StatusCode::FORBIDDEN);
    }
    let mut pg = state.pg.lock().await;
    owner_name(&mut pg, tenant_id, phone_id)
        .await
        .map_err(|e| state.db_fail("phone support", &e))?
        .map(|name| Json(Owner { name }))
        .ok_or(StatusCode::FORBIDDEN)
}

async fn status(
    State(state): State<AppState>,
    body: Result<Json<StatusReport>, JsonRejection>,
) -> Result<StatusCode, StatusCode> {
    let secret = state.phone.secret()?;
    let Json(StatusReport { proof, status }) = body.map_err(|_| StatusCode::BAD_REQUEST)?;
    let mac = STANDARD
        .decode(&proof.mac)
        .map_err(|_| StatusCode::BAD_REQUEST)?;
    let short = |s: &str| (1..=32).contains(&s.len()) && s.chars().all(|c| c.is_ascii_graphic());
    if !short(&status.app) || !short(&status.android) {
        return Err(StatusCode::BAD_REQUEST);
    }
    let (tenant_id, phone_id) = (proof.tenant_id, proof.phone_id);
    // 署名が通るまで DB に触れない
    if !state.phone.is_recent(proof.at)
        || !secret
            .phone_key(tenant_id, phone_id)
            .verify_status(tenant_id, phone_id, proof.at, &mac)
    {
        return Err(StatusCode::FORBIDDEN);
    }
    let status = serde_json::to_value(status).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let mut pg = state.pg.lock().await;
    save_status(&mut pg, tenant_id, phone_id, status)
        .await
        .map_err(|e| state.db_fail("phone status", &e))?
        .then_some(StatusCode::NO_CONTENT)
        .ok_or(StatusCode::FORBIDDEN)
}

async fn verify(
    State(state): State<AppState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    body: Result<Json<Verify>, JsonRejection>,
) -> Result<Json<VerifyResults>, StatusCode> {
    let secret = state.phone.secret()?;
    let Json(Verify { answers, card_id }) = body.map_err(|_| StatusCode::BAD_REQUEST)?;
    if answers.len() > MAX_ANSWERS {
        return Err(StatusCode::BAD_REQUEST);
    }
    let mut pg = state.pg.lock().await;
    let phones = verify_phones(&mut pg, tenant_id)
        .await
        .map_err(|e| state.db_fail("phone verify", &e))?;
    let ids: Vec<Uuid> = phones.iter().map(|p| p.id).collect();
    let matched = match_answers(&state.phone, secret, tenant_id, &answers, &ids);
    let card_id = card_id
        .map(|c| normalize_card_id(&c))
        .filter(|c| !c.is_empty());
    if let ([(_, phone, _)], Some(card_id)) = (matched.as_slice(), card_id) {
        remember_card(&mut pg, tenant_id, ids[*phone], card_id)
            .await
            .map_err(|e| state.db_fail("phone card", &e))?;
    }
    let results = matched
        .into_iter()
        .map(|(index, phone, status)| Verified {
            index,
            employee_id: phones[phone].employee_id,
            name: phones[phone].name.clone(),
            nfc_id: phones[phone].nfc_id.clone(),
            handle: secret.handle(tenant_id, phones[phone].id),
            status,
        })
        .collect();
    Ok(Json(VerifyResults { results }))
}

/// `X-User-Role` がちょうど 1 つの `admin` のときだけ通す (無い・ほか・2 つ以上は 403)。
/// auth-worker の画面用の proxy だけが、検証済みの JWT の役割を入れる (端末の鍵の要求には付かない)
async fn require_admin(req: Request, next: Next) -> Result<Response, StatusCode> {
    if !is_admin(req.headers()) {
        return Err(StatusCode::FORBIDDEN);
    }
    Ok(next.run(req).await)
}

/// 管理者のほかに、キオスクの鍵も通す。キオスクは免許証と顔認証で本人を確かめてから呼ぶ
/// (alc-app の `IcCardRegistration.vue`。IC カードの登録と同じ信頼の置き方)。
/// `X-Device-Role` は auth-worker の端末用の proxy だけが、検証済みの鍵の役割を入れる
async fn require_admin_or_kiosk(req: Request, next: Next) -> Result<Response, StatusCode> {
    if !has_device_role(req.headers(), b"device-kiosk") && !is_admin(req.headers()) {
        return Err(StatusCode::FORBIDDEN);
    }
    Ok(next.run(req).await)
}

/// 管理者のほかに、運行管理者席の鍵も通す (一覧を見るだけの口)
async fn require_admin_or_seat(req: Request, next: Next) -> Result<Response, StatusCode> {
    if !has_device_role(req.headers(), b"device-tenko-manager") && !is_admin(req.headers()) {
        return Err(StatusCode::FORBIDDEN);
    }
    Ok(next.run(req).await)
}

fn has_device_role(headers: &HeaderMap, role: &[u8]) -> bool {
    !headers.contains_key("X-User-Role") && only_value(headers, "X-Device-Role") == Some(role)
}

fn is_admin(headers: &HeaderMap) -> bool {
    only_value(headers, "X-User-Role") == Some(b"admin")
}

/// ちょうど 1 つだけ在るヘッダの値
fn only_value<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a [u8]> {
    let mut values = headers.get_all(name).iter();
    match (values.next(), values.next()) {
        (Some(value), None) => Some(value.as_bytes()),
        _ => None,
    }
}

/// 会社 (`X-Tenant-ID`) の要る口
pub fn router() -> Router<AppState> {
    Router::new()
        .route("/employee-phones", get(list))
        .route("/employee-phones/{id}", delete(remove))
        .route_layer(middleware::from_fn(require_admin))
        .route(
            "/employee-phones/overview",
            get(overview).route_layer(middleware::from_fn(require_admin_or_seat)),
        )
        .route(
            "/employee-phones/register-codes",
            post(register_code).route_layer(middleware::from_fn(require_admin_or_kiosk)),
        )
        .route("/phone-tenko/verify", post(verify))
}

/// 会社なしの口。**この 4 本だけ** (コードか携帯の鍵の署名で会社が決まる。`X-Tenant-ID` は在っても見ない)
pub fn public_router() -> Router<AppState> {
    Router::new()
        .route("/employee-phones/claim", post(claim))
        .route("/employee-phones/unregister", post(unregister))
        .route("/employee-phones/support", post(support))
        .route("/employee-phones/status", post(status))
        .route_layer(DefaultBodyLimit::max(PUBLIC_BODY_LIMIT))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn labels() {
        assert_eq!(valid_label(" Pixel 9 ").as_deref(), Some("Pixel 9"));
        assert!(valid_label(&"あ".repeat(64)).is_some());
        for bad in ["", "  ", "a\0b", &"あ".repeat(65)] {
            assert_eq!(valid_label(bad), None);
        }
    }
}
