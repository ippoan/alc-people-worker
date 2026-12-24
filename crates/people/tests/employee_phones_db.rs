//! 携帯で点呼の登録と検算の口を実 DB で通す (Refs ippoan/alc-app#1237)。接続は本番の worker と同じ実行用ロール
//! `alc_api_rt` (RLS が効く)。携帯の側は、返ってきた鍵で署名を作って真似る。

mod support;

use axum::body::Body;
use axum::http::Request;
use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use hmac::{Hmac, KeyInit, Mac};
use people::phone_tenko::values_router;
use serde_json::{json, Value};
use sha2::Sha256;
use support::{
    admin, app, assert_logs_clean, broken_client, build, build_with, call, call_with, client_as,
    employee, phone_tenko, rt_client, tenant, App, Got, NOW_MS, PHONE_SECRET, READ_ONLY_ROLE,
};
use tower::ServiceExt;
use uuid::Uuid;

const ADMIN: &[(&str, &str)] = &[("X-User-Role", "admin")];
const CODES: &str = "/api/employee-phones/register-codes";
const CLAIM: &str = "/api/employee-phones/claim";
const UNREGISTER: &str = "/api/employee-phones/unregister";
const VERIFY: &str = "/api/phone-tenko/verify";

async fn exec(sql: &str, params: &[&(dyn tokio_postgres::types::ToSql + Sync)]) -> u64 {
    admin().await.execute(sql, params).await.unwrap()
}

fn hmac(key: &[u8], parts: &[&[u8]]) -> Vec<u8> {
    let mut m = Hmac::<Sha256>::new_from_slice(key).unwrap();
    parts.iter().for_each(|p| m.update(p));
    m.finalize().into_bytes().to_vec()
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// 元から導いた値の先頭 8 バイト
fn derived(message: String) -> Vec<u8> {
    let root = hmac(PHONE_SECRET.as_bytes(), &[b"alc-phone-tenko-root-v1"]);
    hmac(&root, &[message.as_bytes()])[..8].to_vec()
}

/// `ago` 分前に点呼端末が出していた値
fn beacon(tenant: Uuid, ago: i64) -> Vec<u8> {
    derived(format!("beacon{tenant}{}", NOW_MS / 60_000 - ago))
}

/// 携帯の状態 (画面オン・電池 85 %)
const PHONE_STATUS: u8 = 0xd5;

/// 登録を終えた携帯
struct Phone {
    tenant: Uuid,
    id: Uuid,
    key: Vec<u8>,
}

impl Phone {
    /// `ago` 分前の値への答え (状態は暗号化して送る)
    fn answer(&self, ago: i64) -> Value {
        let value = beacon(self.tenant, ago);
        let nonce = [1, 2, 3, 4];
        let once = hmac(&self.key, &[b"alc-phone-tenko-v2", &value, &nonce]);
        let sealed = PHONE_STATUS ^ hmac(&once, &[b"status"])[0];
        let mac = hmac(&once, &[b"mac", &[sealed]]);
        json!({ "value": hex(&value), "status": sealed, "nonce": hex(&nonce), "mac": hex(&mac[..12]) })
    }

    /// 状態が平文の古い形の答え (受けない)
    fn plain_answer(&self) -> Value {
        let value = beacon(self.tenant, 0);
        let nonce = [1, 2, 3, 4];
        let mac = hmac(
            &self.key,
            &[b"alc-phone-tenko-v1", &value, &[PHONE_STATUS], &nonce],
        );
        json!({ "value": hex(&value), "status": PHONE_STATUS, "nonce": hex(&nonce), "mac": hex(&mac[..12]) })
    }

    fn unregister_mac(&self) -> String {
        let message = format!("alc-phone-unregister-v1{}{}", self.tenant, self.id);
        STANDARD.encode(hmac(&self.key, &[message.as_bytes()]))
    }

    fn unregister_body(&self) -> Value {
        json!({ "tenant_id": self.tenant, "phone_id": self.id, "mac": self.unregister_mac() })
    }
}

const SUPPORT: &str = "/api/employee-phones/support";

/// `ago` 秒前に署名した、サポートを受ける携帯の証明
fn support_body(phone: &Phone, ago: i64) -> Value {
    let at = NOW_MS / 1000 - ago;
    let message = format!("alc-phone-support-v1{}{}{at}", phone.tenant, phone.id);
    let mac = STANDARD.encode(hmac(&phone.key, &[message.as_bytes()]));
    json!({ "tenant_id": phone.tenant, "phone_id": phone.id, "at": at, "mac": mac })
}

const STATUS: &str = "/api/employee-phones/status";
const OVERVIEW: &str = "/api/employee-phones/overview";
/// 運行管理者席の鍵
const SEAT: &[(&str, &str)] = &[("X-Device-Role", "device-tenko-manager")];

fn status_body(phone: &Phone, status: Value) -> Value {
    let at = NOW_MS / 1000;
    let message = format!("alc-phone-status-v1{}{}{at}", phone.tenant, phone.id);
    let mac = STANDARD.encode(hmac(&phone.key, &[message.as_bytes()]));
    json!({ "tenant_id": phone.tenant, "phone_id": phone.id, "at": at, "mac": mac, "status": status })
}

fn app_status(can_control: bool) -> Value {
    json!({ "app": "0.1.31", "android": "11", "can_control": can_control, "notifications": true, "nfc": true, "nearby": null })
}

async fn support(app: &App, body: Value) -> u16 {
    call(app, "POST", SUPPORT, None, Some(body)).await.status
}

async fn code(app: &App, t: Uuid, e: Uuid) -> String {
    let got = call_with(
        app,
        "POST",
        CODES,
        Some(t),
        ADMIN,
        Some(json!({ "employee_id": e })),
    )
    .await;
    assert_eq!(got.status, 200);
    got.json()["code"].as_str().unwrap().to_owned()
}

async fn claim(app: &App, code: &str, label: &str) -> Got {
    call(
        app,
        "POST",
        CLAIM,
        None,
        Some(json!({ "code": code, "label": label })),
    )
    .await
}

async fn register(app: &App, t: Uuid, e: Uuid, label: &str) -> Phone {
    claimed(claim(app, &code(app, t, e).await, label).await, t)
}

fn claimed(got: Got, t: Uuid) -> Phone {
    assert_eq!(got.status, 200);
    let j = got.json();
    let uuid = |k: &str| j[k].as_str().unwrap().parse::<Uuid>().unwrap();
    assert_eq!(uuid("tenant_id"), t);
    Phone {
        tenant: t,
        id: uuid("phone_id"),
        key: STANDARD.decode(j["key"].as_str().unwrap()).unwrap(),
    }
}

async fn verify(app: &App, t: Uuid, answers: &[Value]) -> Value {
    let got = call(
        app,
        "POST",
        VERIFY,
        Some(t),
        Some(json!({ "answers": answers })),
    )
    .await;
    assert_eq!(got.status, 200);
    got.json()["results"].clone()
}

async fn unregister(app: &App, body: Value) -> u16 {
    call(app, "POST", UNREGISTER, None, Some(body)).await.status
}

#[tokio::test]
async fn register_list_and_verify() {
    let app = app().await;
    let (t, other) = (tenant().await, tenant().await);
    let e = employee(t, "甲 太郎").await;
    exec(
        "UPDATE alc_api.employees SET nfc_id = '2023040120280331' WHERE id = $1",
        &[&e],
    )
    .await;

    let got = call_with(
        &app,
        "POST",
        CODES,
        Some(t),
        ADMIN,
        Some(json!({ "employee_id": e })),
    )
    .await;
    let issued = got.json();
    let issued_code = issued["code"].as_str().unwrap();
    assert_eq!(issued_code.len(), 43);
    // 期限は 10 分後。平文のコードは DB に無い
    let row = admin()
        .await
        .query_one(
            "SELECT code_expires_at = $2::text::timestamptz, code_expires_at - created_at = interval '10 minutes', \
             code_hash = encode(sha256(convert_to($3, 'UTF8')), 'hex') \
             FROM alc_api.employee_phones WHERE employee_id = $1",
            &[&e, &issued["expires_at"].as_str().unwrap(), &issued_code],
        )
        .await
        .unwrap();
    assert!(row.get::<_, bool>(0) && row.get::<_, bool>(1) && row.get::<_, bool>(2));

    // 読まれるまでは一覧に出ない
    let list_uri = format!("/api/employee-phones?employee_id={e}");
    let list = |t| call_with(&app, "GET", &list_uri, Some(t), ADMIN, None);
    assert_eq!(list(t).await.json(), json!([]));

    let first = claimed(claim(&app, issued_code, " Pixel 9 ").await, t);
    let second = register(&app, t, e, "Galaxy").await;
    let phones = list(t).await.json();
    assert_eq!(phones.as_array().unwrap().len(), 2);
    assert_eq!(phones[0]["id"], json!(first.id));
    assert_eq!(phones[0]["label"], "Pixel 9");
    assert!(phones[0]["registered_at"].is_string());
    assert_eq!(list(other).await.json(), json!([]));

    // いまの分と前の 2 つの値だけ。通った答えの番号だけが返る (落ちた分は何も返さない)
    let mut wrong_status = second.answer(0);
    wrong_status["status"] = json!(wrong_status["status"].as_u64().unwrap() ^ 1);
    let mut wrong_mac = second.answer(0);
    wrong_mac["mac"] = json!("0".repeat(24));
    let mut wrong_nonce = second.answer(0);
    wrong_nonce["nonce"] = json!("0102030");
    let mut short_mac = second.answer(0);
    short_mac["mac"] = json!("00");
    let mut upper_value = second.answer(0);
    upper_value["value"] = json!("G".repeat(16));
    let stranger = Phone {
        tenant: t,
        id: second.id,
        key: vec![0; 32],
    };
    let answers = [
        second.answer(3),
        second.answer(2),
        second.answer(1),
        wrong_status,
        wrong_mac,
        wrong_nonce,
        short_mac,
        upper_value,
        second.answer(-1),
        second.answer(0),
        first.answer(0),
        second.plain_answer(),
        stranger.answer(0),
    ];
    let handle = |p: &Phone| hex(&derived(format!("phone-handle{t}{}", p.id)));
    // 同じ人の 2 台は handle だけが違う。携帯の ID と鍵は入らない (完全一致)
    let hit = |i: usize, p: &Phone| json!({ "index": i, "employee_id": e, "name": "甲 太郎", "nfc_id": "2023040120280331", "handle": handle(p), "status": PHONE_STATUS });
    assert_ne!(handle(&first), handle(&second));
    // 別の要求でも同じ
    for _ in 0..2 {
        assert_eq!(
            verify(&app, t, &answers).await,
            json!([
                hit(1, &second),
                hit(2, &second),
                hit(9, &second),
                hit(10, &first)
            ])
        );
    }
    // 他社の点呼端末からは名前が返らない (その会社の値に答えさせても)
    assert_eq!(verify(&app, other, &answers).await, json!([]));
    let moved = Phone {
        tenant: other,
        id: second.id,
        key: second.key.clone(),
    };
    assert_eq!(verify(&app, other, &[moved.answer(0)]).await, json!([]));
    assert_logs_clean(&app, &[]);
    assert!(app.logs().is_empty());
}

#[tokio::test]
async fn codes_work_once_and_expire() {
    let app = app().await;
    let t = tenant().await;
    let e = employee(t, "乙 次郎").await;

    // 同時に 2 回読んでも 1 回だけ通る
    let once = code(&app, t, e).await;
    let app2 = support::app().await;
    let (a, b) = tokio::join!(claim(&app, &once, "A"), claim(&app2, &once, "B"));
    let mut statuses = [a.status, b.status];
    statuses.sort();
    assert_eq!(statuses, [200, 404]);
    assert_eq!(claim(&app, &once, "C").await.status, 404);

    let expired = code(&app, t, e).await;
    exec(
        "UPDATE alc_api.employee_phones SET code_expires_at = now() - interval '1 second' \
         WHERE employee_id = $1 AND registered_at IS NULL",
        &[&e],
    )
    .await;
    let got = claim(&app, &expired, "D").await;
    assert_eq!((got.status, got.body.len()), (404, 0));
    assert_eq!(claim(&app, "no-such-code", "D").await.status, 404);

    // 機種名が悪い要求はコードを使い切らない
    let kept = code(&app, t, e).await;
    for bad in ["", "a\nb", &"x".repeat(65)] {
        assert_eq!(claim(&app, &kept, bad).await.status, 400);
    }
    assert_eq!(
        call(&app, "POST", CLAIM, None, Some(json!({})))
            .await
            .status,
        400
    );
    // 会社なしの口は大きい本文を読まない (中身が正しくても 400)
    let padded = json!({ "code": kept, "label": "E", "pad": "x".repeat(5000) });
    assert_eq!(
        call(&app, "POST", CLAIM, None, Some(padded)).await.status,
        400
    );
    assert_eq!(claim(&app, &kept, "E").await.status, 200);
    assert!(app.logs().is_empty());
}

#[tokio::test]
async fn admin_only() {
    let app = app().await;
    let t = tenant().await;
    let e = employee(t, "丙 三郎").await;
    let phone = register(&app, t, e, "P").await;
    let list = format!("/api/employee-phones?employee_id={e}");
    let one = format!("/api/employee-phones/{}", phone.id);
    let body = || Some(json!({ "employee_id": e }));

    let not_admin: [&[(&str, &str)]; 9] = [
        &[],
        &[("X-User-Role", "member")],
        &[("X-User-Role", "Admin")],
        &[("X-User-Role", "device-kiosk")],
        &[("X-User-Role", "admin"), ("X-User-Role", "member")],
        &[("X-Device-Role", "admin")],
        &[("X-Device-Role", "device-bp-station")],
        &[("X-Device-Role", "device-kiosk"), ("X-Device-Role", "x")],
        &[("X-Device-Role", "device-kiosk"), ("X-User-Role", "member")],
    ];
    for headers in not_admin {
        for (method, uri, body) in [
            ("POST", CODES, body()),
            ("GET", list.as_str(), None),
            ("DELETE", one.as_str(), None),
            ("GET", OVERVIEW, None),
        ] {
            let got = call_with(&app, method, uri, Some(t), headers, body).await;
            assert_eq!(
                (got.status, got.body.len()),
                (403, 0),
                "{method} {headers:?}"
            );
        }
    }
    // キオスクの鍵に開くのは、登録のコードを出す口だけ
    let kiosk: &[(&str, &str)] = &[("X-Device-Role", "device-kiosk")];
    for (method, uri, body, status) in [
        ("POST", CODES, body(), 200),
        ("GET", list.as_str(), None, 403),
        ("DELETE", one.as_str(), None, 403),
        ("GET", OVERVIEW, None, 403),
    ] {
        let got = call_with(&app, method, uri, Some(t), kiosk, body).await;
        assert_eq!(got.status, status, "{method} {uri}");
    }
    // 運行管理者席の鍵に開くのは、全員分の一覧を見る口だけ
    for (method, uri, body, status) in [
        ("GET", OVERVIEW, None, 200),
        ("POST", CODES, body(), 403),
        ("GET", list.as_str(), None, 403),
        ("DELETE", one.as_str(), None, 403),
    ] {
        let got = call_with(&app, method, uri, Some(t), SEAT, body).await;
        assert_eq!(got.status, status, "{method} {uri}");
    }
    // 会社が無ければ、管理者でも 401。検算も同じ
    assert_eq!(
        call_with(&app, "POST", CODES, None, ADMIN, body())
            .await
            .status,
        401
    );
    assert_eq!(
        call(&app, "POST", VERIFY, None, Some(json!({ "answers": [] })))
            .await
            .status,
        401
    );
    assert_eq!(
        verify(&app, t, &[phone.answer(0)])
            .await
            .as_array()
            .unwrap()
            .len(),
        1
    );

    // 形の悪い要求は固定の 400 (本文は空)
    for (method, uri, body) in [
        ("POST", CODES, Some(json!({ "employee_id": "x" }))),
        ("GET", "/api/employee-phones?employee_id=x", None),
        ("GET", "/api/employee-phones", None),
        ("DELETE", "/api/employee-phones/x", None),
    ] {
        let got = call_with(&app, method, uri, Some(t), ADMIN, body).await;
        assert_eq!((got.status, got.body.len()), (400, 0), "{method} {uri}");
    }
    let too_many = vec![phone.answer(0); 101];
    for body in [json!({ "answers": too_many }), json!({ "answers": [{}] })] {
        let got = call(&app, "POST", VERIFY, Some(t), Some(body)).await;
        assert_eq!((got.status, got.body.len()), (400, 0));
    }
    assert_eq!(
        verify(&app, t, &vec![phone.answer(0); 100])
            .await
            .as_array()
            .unwrap()
            .len(),
        100
    );
}

#[tokio::test]
async fn retired_and_deleted_employees_are_out() {
    let app = app().await;
    let (t, other) = (tenant().await, tenant().await);
    let e = employee(t, "丁 四郎").await;
    let phone = register(&app, t, e, "P").await;
    let issue = |t: Uuid| {
        call_with(
            &app,
            "POST",
            CODES,
            Some(t),
            ADMIN,
            Some(json!({ "employee_id": e })),
        )
    };
    assert_eq!(issue(other).await.status, 404);

    let retire = |days: i32| async move {
        exec(
            "UPDATE alc_api.employees SET retire_date = (now() AT TIME ZONE 'Asia/Tokyo')::date + $2::int WHERE id = $1",
            &[&e, &days],
        )
        .await
    };
    // 退職日の当日までは在籍
    for (days, hits, issued) in [(0, 1, 200), (-1, 0, 404)] {
        retire(days).await;
        assert_eq!(
            verify(&app, t, &[phone.answer(0)])
                .await
                .as_array()
                .unwrap()
                .len(),
            hits
        );
        assert_eq!(issue(t).await.status, issued);
    }
    exec(
        "UPDATE alc_api.employees SET retire_date = NULL, deleted_at = now() WHERE id = $1",
        &[&e],
    )
    .await;
    assert_eq!(verify(&app, t, &[phone.answer(0)]).await, json!([]));
    assert_eq!(issue(t).await.status, 404);
}

#[tokio::test]
async fn status_is_saved_for_a_live_registration() {
    let app = app().await;
    let t = tenant().await;
    let e = employee(t, "壬 九郎").await;
    let phone = register(&app, t, e, "P").await;
    let list_uri = format!("/api/employee-phones?employee_id={e}");
    let first = || async {
        let got = call_with(&app, "GET", &list_uri, Some(t), ADMIN, None).await;
        got.json()[0].clone()
    };
    let send = |body: Value| async { call(&app, "POST", STATUS, None, Some(body)).await.status };
    // まだ知らせていない携帯は null
    assert_eq!(first().await["status"], json!(null));
    assert_eq!(first().await["status_at"], json!(null));

    // 決めた項目だけを、最新の 1 件で上書きする
    let mut extra = app_status(false);
    extra["other"] = json!("x");
    assert_eq!(send(status_body(&phone, extra)).await, 204);
    assert_eq!(first().await["status"], app_status(false));
    assert_eq!(send(status_body(&phone, app_status(true))).await, 204);
    assert_eq!(first().await["status"], app_status(true));
    assert!(first().await["status_at"].is_string());

    // 形が違う・署名が違う・ほかの用途の署名では書かない
    let with = |k: &str, v: Value| {
        let mut status = app_status(false);
        status[k] = v;
        status_body(&phone, status)
    };
    let mut support_mac = status_body(&phone, app_status(false));
    support_mac["mac"] = support_body(&phone, 0)["mac"].clone();
    let mut old = status_body(&phone, app_status(false));
    old["at"] = json!(NOW_MS / 1000 - 400);
    for (body, status) in [
        (with("app", json!("")), 400),
        (with("app", json!("a".repeat(33))), 400),
        (with("android", json!("1 1")), 400),
        (with("can_control", json!("yes")), 400),
        (json!({}), 400),
        (support_mac, 403),
        (old, 403),
    ] {
        assert_eq!(send(body).await, status);
    }
    assert_eq!(first().await["status"], app_status(true));

    // 登録を消した携帯からは受けない
    assert_eq!(unregister(&app, phone.unregister_body()).await, 204);
    assert_eq!(send(status_body(&phone, app_status(true))).await, 403);
}

/// 全員分の一覧: 登録済みで在籍の人の携帯だけを、名前と状態つきで。ほかの会社の分は出ない
#[tokio::test]
async fn overview_lists_phones_in_service() {
    let app = app().await;
    let (t, other) = (tenant().await, tenant().await);
    let (a, b) = (employee(t, "A 一郎").await, employee(t, "B 二郎").await);
    let phone = register(&app, t, a, "P").await;
    register(&app, t, b, "Q").await;
    code(&app, t, a).await; // 読まれていないコードは出ない
    let body = status_body(&phone, app_status(true));
    assert_eq!(
        call(&app, "POST", STATUS, None, Some(body)).await.status,
        204
    );
    let get = |t| call_with(&app, "GET", OVERVIEW, Some(t), SEAT, None);
    let all = get(t).await.json();
    let names: Vec<_> = all
        .as_array()
        .unwrap()
        .iter()
        .map(|p| &p["employee_name"])
        .collect();
    assert_eq!(names, ["A 一郎", "B 二郎"]);
    assert_eq!(all[0]["label"], "P");
    assert_eq!(all[0]["status"], app_status(true));
    assert_eq!(all[1]["status"], json!(null));
    assert_eq!(get(other).await.json(), json!([]));
    exec(
        "UPDATE alc_api.employees SET deleted_at = now() WHERE id = $1",
        &[&b],
    )
    .await;
    assert_eq!(get(t).await.json().as_array().unwrap().len(), 1);
}

#[tokio::test]
async fn support_needs_a_live_registration() {
    let app = app().await;
    let (t, other) = (tenant().await, tenant().await);
    let e = employee(t, "辛 八郎").await;
    let phone = register(&app, t, e, "P").await;
    assert_eq!(support(&app, support_body(&phone, 0)).await, 200);
    assert_eq!(support(&app, support_body(&phone, 200)).await, 200);
    let got = call(&app, "POST", SUPPORT, None, Some(support_body(&phone, 0))).await;
    assert_eq!(got.json(), json!({ "name": "辛 八郎" }));
    // 古い・先すぎる時刻の署名は使い回せない
    assert_eq!(support(&app, support_body(&phone, 400)).await, 403);
    assert_eq!(support(&app, support_body(&phone, -400)).await, 403);

    let with = |k: &str, v: Value| {
        let mut body = support_body(&phone, 0);
        body[k] = v;
        body
    };
    let stranger = register(&app, t, e, "Q").await;
    for (body, status) in [
        (with("phone_id", json!(stranger.id)), 403),
        (with("tenant_id", json!(other)), 403),
        (with("mac", json!("")), 403),
        (with("mac", json!("*")), 400),
        (with("at", json!("x")), 400),
        (json!({}), 400),
    ] {
        assert_eq!(support(&app, body).await, status);
    }

    // 退職した人の携帯・登録を消した携帯は、鍵が残っていても通らない
    let retire = |days: i32| async move {
        exec(
            "UPDATE alc_api.employees SET retire_date = (now() AT TIME ZONE 'Asia/Tokyo')::date + $2::int WHERE id = $1",
            &[&e, &days],
        )
        .await
    };
    retire(-1).await;
    assert_eq!(support(&app, support_body(&phone, 0)).await, 403);
    retire(1).await;
    assert_eq!(support(&app, support_body(&phone, 0)).await, 200);
    assert_eq!(unregister(&app, phone.unregister_body()).await, 204);
    assert_eq!(support(&app, support_body(&phone, 0)).await, 403);
}

#[tokio::test]
async fn removal_takes_effect_at_once() {
    let app = app().await;
    let (t, other) = (tenant().await, tenant().await);
    let e = employee(t, "戊 五郎").await;
    let a = register(&app, t, e, "A").await;
    let b = register(&app, t, e, "B").await;
    let c = register(&app, t, e, "C").await;
    let all = || [a.answer(0), b.answer(0), c.answer(0)];
    let indexes = |v: Value| -> Vec<u64> {
        v.as_array()
            .unwrap()
            .iter()
            .map(|r| r["index"].as_u64().unwrap())
            .collect()
    };
    assert_eq!(indexes(verify(&app, t, &all()).await), [0, 1, 2]);

    // 本人の削除で通らないもの: 他の携帯の id・電波の署名 (12 バイト)・他社の id・形の悪い署名
    let with = |k: &str, v: Value| {
        let mut body = a.unregister_body();
        body[k] = v;
        body
    };
    let once = hmac(
        &a.key,
        &[b"alc-phone-tenko-v2", &beacon(t, 0), &[1, 2, 3, 4]],
    );
    let sealed = a.answer(0)["status"].as_u64().unwrap() as u8;
    let radio = hmac(&once, &[b"mac", &[sealed]]);
    for (body, status) in [
        (with("phone_id", json!(b.id)), 403),
        (with("tenant_id", json!(other)), 403),
        (with("mac", json!(STANDARD.encode(&radio[..12]))), 403),
        (with("mac", json!(STANDARD.encode(&radio))), 403),
        (with("mac", json!("")), 403),
        (with("mac", json!("***")), 400),
        (json!({}), 400),
    ] {
        assert_eq!(unregister(&app, body).await, status);
    }
    // 他社の管理者は消せない
    let delete = |t: Uuid, id: Uuid| {
        let uri = format!("/api/employee-phones/{id}");
        let app = &app;
        async move {
            call_with(app, "DELETE", &uri, Some(t), ADMIN, None)
                .await
                .status
        }
    };
    assert_eq!(delete(other, a.id).await, 404);
    assert_eq!(indexes(verify(&app, t, &all()).await), [0, 1, 2]);

    // 本人の削除 → 直後から返らず、同じ人のほかの携帯は返る。2 回目も 204
    assert_eq!(unregister(&app, a.unregister_body()).await, 204);
    assert_eq!(indexes(verify(&app, t, &all()).await), [1, 2]);
    assert_eq!(unregister(&app, a.unregister_body()).await, 204);
    // 管理者の削除 → 同じ。もう無ければ 404。本人の削除は 204
    assert_eq!(delete(t, b.id).await, 204);
    assert_eq!(indexes(verify(&app, t, &all()).await), [2]);
    assert_eq!(delete(t, b.id).await, 404);
    assert_eq!(unregister(&app, b.unregister_body()).await, 204);
    let left = admin()
        .await
        .query_one(
            "SELECT count(*) FROM alc_api.employee_phones WHERE employee_id = $1",
            &[&e],
        )
        .await
        .unwrap();
    assert_eq!(left.get::<_, i64>(0), 1);
    assert!(app.logs().is_empty());
}

#[tokio::test]
async fn no_secret_is_503() {
    let t = tenant().await;
    let ok = app().await;
    let e = employee(t, "己 六郎").await;
    let phone = register(&ok, t, e, "P").await;
    let unread = code(&ok, t, e).await;
    for secret in [None, Some("short")] {
        let app = build_with(rt_client().await, phone_tenko(secret));
        let issue = call_with(
            &app,
            "POST",
            CODES,
            Some(t),
            ADMIN,
            Some(json!({ "employee_id": e })),
        )
        .await;
        assert_eq!(issue.status, 503);
        assert_eq!(claim(&app, &unread, "Q").await.status, 503);
        assert_eq!(unregister(&app, phone.unregister_body()).await, 503);
        assert_eq!(support(&app, support_body(&phone, 0)).await, 503);
        let body = json!({ "answers": [phone.answer(0)] });
        assert_eq!(
            call(&app, "POST", VERIFY, Some(t), Some(body)).await.status,
            503
        );
    }
    // コードは使い切られていない
    assert_eq!(claim(&ok, &unread, "Q").await.status, 200);
}

/// 携帯の中のカード (交通系 IC) を覚える・外す
#[tokio::test]
async fn companion_card_is_remembered_and_released() {
    let app = app().await;
    let (t, other) = (tenant().await, tenant().await);
    let e = employee(t, "辛 八郎").await;
    let old = register(&app, t, e, "P").await;
    let new = register(&app, t, e, "P").await;
    let tap = |phones: Vec<&Phone>, card: &str| {
        let answers: Vec<Value> = phones.iter().map(|p| p.answer(0)).collect();
        let body = json!({ "answers": answers, "card_id": card });
        let app = &app;
        async move {
            let got = call(app, "POST", VERIFY, Some(t), Some(body)).await;
            assert_eq!(got.status, 200);
        }
    };
    let look = |t: Uuid, card: &'static str| {
        let app = &app;
        async move {
            let body = json!({ "card_id": card });
            let got = call(
                app,
                "POST",
                "/api/timecard/cards/lookup",
                Some(t),
                Some(body),
            )
            .await;
            let body = String::from_utf8(got.body.to_vec()).unwrap();
            (got.status, body)
        }
    };
    let phone_card = || (404, r#"{"phone_card":true}"#.to_owned());
    let unknown = || (404, String::new());

    // 空のカード・答えが 1 つに決まらない回では覚えない
    tap(vec![&new], " : ").await;
    tap(vec![], "0102030405060708").await;
    tap(vec![&old, &new], "0102030405060708").await;
    assert_eq!(look(t, "0102030405060708").await, unknown());

    // 1 回で覚える。書き方が違っても同じカード。番号そのものは残さない。ほかの会社には効かない
    tap(vec![&old], "01:02:03:04:05:06:07:08").await;
    assert_eq!(look(t, "0102030405060708").await, phone_card());
    assert_eq!(look(other, "0102030405060708").await, unknown());
    let hash: String = admin()
        .await
        .query_one(
            "SELECT companion_card_hash FROM alc_api.employee_phones WHERE id = $1",
            &[&old.id],
        )
        .await
        .unwrap()
        .get(0);
    assert!(hash.len() == 64 && !hash.contains("0102030405060708"));

    // 登録し直した携帯に移る。いまの登録を消せば普通のカードに戻る (古い行が残っていても)
    tap(vec![&new], "0102030405060708").await;
    assert_eq!(unregister(&app, new.unregister_body()).await, 204);
    assert_eq!(look(t, "0102030405060708").await, unknown());

    // IC カードとして登録すれば、その人のカード。登録済みのカードと免許証は覚えない
    tap(vec![&old], "0102030405060708").await;
    let add = |card: &str| {
        let sql = "INSERT INTO alc_api.timecard_cards (tenant_id, employee_id, card_id) VALUES ($1, $2, $3)";
        let card = card.to_owned();
        async move { exec(sql, &[&t, &e, &card]).await }
    };
    add("0102030405060708").await;
    assert_eq!(look(t, "0102030405060708").await.0, 200);
    add("1111111111111111").await;
    exec(
        "UPDATE alc_api.employees SET nfc_id = '2023040120280331' WHERE id = $1",
        &[&e],
    )
    .await;
    tap(vec![&old], "1111111111111111").await;
    tap(vec![&old], "2023040120280331").await;
    exec(
        "DELETE FROM alc_api.timecard_cards WHERE tenant_id = $1",
        &[&t],
    )
    .await;
    assert_eq!(look(t, "1111111111111111").await, unknown());
    assert_eq!(look(t, "0102030405060708").await, phone_card());

    // 退職した人の携帯の分は使わない
    exec(
        "UPDATE alc_api.employees SET deleted_at = now() WHERE id = $1",
        &[&e],
    )
    .await;
    assert_eq!(look(t, "0102030405060708").await, unknown());
    assert!(app.logs().is_empty());
}

#[tokio::test]
async fn db_failures_are_fixed_words() {
    let t = tenant().await;
    let ok = app().await;
    let e = employee(t, "庚 七郎").await;
    let phone = register(&ok, t, e, "P").await;
    let unread = code(&ok, t, e).await;
    let one = format!("/api/employee-phones/{}", phone.id);
    let list = format!("/api/employee-phones?employee_id={e}");
    let secrets = [t, e, phone.id].map(|u| u.to_string()).to_vec();
    let cases = [
        (
            "POST",
            CODES,
            Some(json!({ "employee_id": e })),
            "register-code",
        ),
        ("GET", list.as_str(), None, "list"),
        ("DELETE", one.as_str(), None, "delete"),
        (
            "POST",
            CLAIM,
            Some(json!({ "code": unread, "label": "Q" })),
            "claim",
        ),
        (
            "POST",
            UNREGISTER,
            Some(phone.unregister_body()),
            "unregister",
        ),
        ("POST", SUPPORT, Some(support_body(&phone, 0)), "support"),
        (
            "POST",
            STATUS,
            Some(status_body(&phone, app_status(true))),
            "status",
        ),
        ("GET", OVERVIEW, None, "overview"),
        (
            "POST",
            VERIFY,
            Some(json!({ "answers": [phone.answer(0)] })),
            "verify",
        ),
    ];
    for (method, uri, body, stage) in &cases {
        let app = build(broken_client().await);
        let got = call_with(&app, method, uri, Some(t), ADMIN, body.clone()).await;
        assert_eq!((got.status, got.body.len()), (500, 0), "{stage}");
        assert!(app.logs()[0].starts_with(&format!("people: phone {stage} failed: db (")));
        assert_logs_clean(&app, &secrets);
    }
    // 読むだけのロールでは書けない (一覧・検算・サポートの確認は通る)
    for (method, uri, body, stage) in &cases {
        let app = build(client_as(READ_ONLY_ROLE).await);
        let got = call_with(&app, method, uri, Some(t), ADMIN, body.clone()).await;
        let reads = ["list", "verify", "support", "overview"].contains(stage);
        assert_eq!(got.status, if reads { 200 } else { 500 }, "{stage}");
        assert_logs_clean(&app, &secrets);
    }
    // カードを覚えるときだけ、検算の口も書く
    let app = build(client_as(READ_ONLY_ROLE).await);
    let body = json!({ "answers": [phone.answer(0)], "card_id": "0102030405060708" });
    let got = call(&app, "POST", VERIFY, Some(t), Some(body)).await;
    assert_eq!((got.status, got.body.len()), (500, 0));
    assert!(app.logs()[0].starts_with("people: phone card failed: db ("));
    assert_logs_clean(&app, &secrets);
}

/// 値の口は AppState (= DB の接続) を持たない router
#[tokio::test]
async fn values_need_no_db() {
    let t = Uuid::new_v4();
    let get = |secret: Option<&'static str>, tenant: Option<Uuid>, method: &'static str| async move {
        let mut req = Request::builder()
            .method(method)
            .uri("/api/phone-tenko/values");
        if let Some(t) = tenant {
            req = req.header("X-Tenant-ID", t.to_string());
        }
        let router = values_router().with_state(phone_tenko(secret));
        router
            .oneshot(req.body(Body::empty()).unwrap())
            .await
            .unwrap()
    };
    let resp = get(Some(PHONE_SECRET), Some(t), "GET").await;
    assert_eq!(resp.status(), 200);
    assert_eq!(resp.headers()["cache-control"], "no-store");
    let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    let from = NOW_MS / 60_000 * 60_000;
    let values: Vec<Value> = (0..5)
        .map(|i| {
            json!({
                "value": hex(&beacon(t, -i)),
                "from_ms": from + i * 60_000,
                "until_ms": from + (i + 1) * 60_000,
            })
        })
        .collect();
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap(),
        json!({ "now_ms": NOW_MS, "values": values })
    );
    assert_eq!(get(None, Some(t), "GET").await.status(), 503);
    assert_eq!(get(Some(PHONE_SECRET), None, "GET").await.status(), 401);
    assert_eq!(get(Some(PHONE_SECRET), Some(t), "POST").await.status(), 405);
}
