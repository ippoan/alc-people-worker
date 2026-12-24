//! 携帯で点呼の値・鍵・署名 (Refs ippoan/alc-app#1237)。DB に触れない部分だけを置く (登録と検算の口は [`crate::employee_phones`])。
//!
//! - 元 = `HMAC(共通の秘密 INTERNAL_SHARED_SECRET, "alc-phone-tenko-root-v1")`。共通の秘密そのものは、この 1 段より先で使わない ([`Secret::new`])
//! - 点呼端末が電波で出す値 = `HMAC(元, "beacon" + 会社 + 何分目か)` の先頭 8 バイト ([`GET /phone-tenko/values`](values_router))
//! - 携帯の鍵 = `HMAC(元, "phone-key" + 会社 + 登録の行)`。**どこにも保存しない** (要求ごとに導いて捨てる)
//! - 携帯の見分けの印 = `HMAC(元, "phone-handle" + 会社 + 登録の行)` の先頭 8 バイト (要求をまたいで同じ。画面が同じ人の 2 台を見分ける)
//! - 携帯の答え = 値・暗号化した状態 1 バイト・乱数・署名 12 バイト。`S = HMAC(携帯の鍵, "alc-phone-tenko-v2" + 値 + 乱数)`、
//!   届く状態 `C = 状態 XOR HMAC(S, "status")[0]`、署名 = `HMAC(S, "mac" + C)` の先頭 12 バイト
//! - 本人の削除の署名 = `HMAC(携帯の鍵, "alc-phone-unregister-v1" + 会社 + 登録の行)` の全 32 バイト
//! - サポートを受けるときの署名 = `HMAC(携帯の鍵, "alc-phone-support-v1" + 会社 + 登録の行 + 時刻)` の全 32 バイト (時刻は unix 秒の 10 進)
//! - アプリの状態を知らせるときの署名 = 上と同じ形で、用途が `"alc-phone-status-v1"`
//!
//! UUID はどれも小文字・ハイフンつきの文字列、何分目かは 10 進の文字列。署名の比較は `hmac` の一定時間の比較だけを使う。
//! 携帯のアプリ (ippoan/AlcoholChecker) と同じ作りで、片方だけ変えると黙って通らなくなる。

use alc_core_wasm::{require_tenant_header, TenantId};
use axum::extract::State;
use axum::http::{header, StatusCode};
use axum::middleware;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Extension, Json, Router};
use hmac::{Hmac, KeyInit, Mac};
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use uuid::Uuid;

/// 共通の秘密の長さの下限 (バイト)。短ければ無いのと同じ扱い
pub const MIN_SECRET_LEN: usize = 32;
const MINUTE_MS: i64 = 60_000;
/// まとめて返す値の数 (いまの分から)
const VALUES_COUNT: i64 = 5;
/// 検算で受ける値の数 (いまの分と、その前の 2 つ)
const ACCEPTED_COUNT: i64 = 3;
const VALUE_LEN: usize = 8;
const ROOT_PURPOSE: &str = "alc-phone-tenko-root-v1";
const ANSWER_PURPOSE: &str = "alc-phone-tenko-v2";
const UNREGISTER_PURPOSE: &str = "alc-phone-unregister-v1";
const SUPPORT_PURPOSE: &str = "alc-phone-support-v1";
const STATUS_PURPOSE: &str = "alc-phone-status-v1";
/// サポートの署名の時刻と、サーバーの時計のずれの上限 (秒)
const SUPPORT_MAX_SKEW: u64 = 300;

type HmacSha256 = Hmac<Sha256>;

fn keyed(key: &[u8], message: &str) -> HmacSha256 {
    let mut mac = HmacSha256::new_from_slice(key).expect("HMAC はどの長さの鍵も受ける");
    mac.update(message.as_bytes());
    mac
}

pub fn to_hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// 小文字の 16 進でちょうど N バイトのときだけ読む
fn from_hex<const N: usize>(s: &str) -> Option<[u8; N]> {
    let digit = |c: u8| match c {
        b'0'..=b'9' => Some(c - b'0'),
        b'a'..=b'f' => Some(c - b'a' + 10),
        _ => None,
    };
    let s = s.as_bytes();
    if s.len() != N * 2 {
        return None;
    }
    let mut out = [0; N];
    for (o, pair) in out.iter_mut().zip(s.chunks_exact(2)) {
        *o = digit(pair[0])? << 4 | digit(pair[1])?;
    }
    Some(out)
}

/// 携帯で点呼だけの元 (32 バイト)。`Debug` は付けない (中身をログに出す口を作らない)
#[derive(Clone)]
pub struct Secret([u8; 32]);

impl Secret {
    /// 共通の秘密から元を導く。無い・短い → `None` (空の鍵で動かさない)
    pub fn new(shared: Option<String>) -> Option<Self> {
        let shared = shared.filter(|s| s.len() >= MIN_SECRET_LEN)?;
        let root = keyed(shared.as_bytes(), ROOT_PURPOSE).finalize();
        Some(Self(root.into_bytes().into()))
    }

    fn beacon(&self, tenant_id: Uuid, minute: i64) -> HmacSha256 {
        keyed(&self.0, &format!("beacon{tenant_id}{minute}"))
    }

    /// 携帯 1 台ごとに決まる値
    fn per_phone(&self, purpose: &str, tenant_id: Uuid, phone_id: Uuid) -> [u8; 32] {
        let message = format!("{purpose}{tenant_id}{phone_id}");
        keyed(&self.0, &message).finalize().into_bytes().into()
    }

    pub fn phone_key(&self, tenant_id: Uuid, phone_id: Uuid) -> PhoneKey {
        PhoneKey(self.per_phone("phone-key", tenant_id, phone_id))
    }

    /// 携帯の見分けの印 (小文字の 16 進 16 桁)
    pub fn handle(&self, tenant_id: Uuid, phone_id: Uuid) -> String {
        to_hex(&self.per_phone("phone-handle", tenant_id, phone_id)[..8])
    }
}

/// 携帯 1 台の鍵
pub struct PhoneKey(pub [u8; 32]);

impl PhoneKey {
    fn answers(&self) -> AnswerKey {
        AnswerKey(keyed(&self.0, ANSWER_PURPOSE))
    }

    /// 本人の削除の署名が合うか (全 32 バイト)
    pub fn verify_unregister(&self, tenant_id: Uuid, phone_id: Uuid, mac: &[u8]) -> bool {
        let message = format!("{UNREGISTER_PURPOSE}{tenant_id}{phone_id}");
        keyed(&self.0, &message).verify_slice(mac).is_ok()
    }

    /// サポートを受けるときの署名が合うか (全 32 バイト)
    pub fn verify_support(&self, tenant_id: Uuid, phone_id: Uuid, at: i64, mac: &[u8]) -> bool {
        self.verify_at(SUPPORT_PURPOSE, tenant_id, phone_id, at, mac)
    }

    /// アプリの状態を知らせるときの署名が合うか (全 32 バイト)
    pub fn verify_status(&self, tenant_id: Uuid, phone_id: Uuid, at: i64, mac: &[u8]) -> bool {
        self.verify_at(STATUS_PURPOSE, tenant_id, phone_id, at, mac)
    }

    fn verify_at(&self, purpose: &str, tenant: Uuid, phone: Uuid, at: i64, mac: &[u8]) -> bool {
        let message = format!("{purpose}{tenant}{phone}{at}");
        keyed(&self.0, &message).verify_slice(mac).is_ok()
    }
}

/// 答えの署名の計算の元。携帯 1 台に答えを何件も当てるので、鍵と用途を入れた所までを使い回す
struct AnswerKey(HmacSha256);

/// 16 進を読んだ後の答え
struct RawAnswer {
    value: [u8; VALUE_LEN],
    /// 届いたままの状態 (暗号化されている)
    status: u8,
    nonce: [u8; 4],
    mac: [u8; 12],
}

impl AnswerKey {
    /// 署名が合えば、開いた後の状態
    fn open(&self, a: &RawAnswer) -> Option<u8> {
        let mut m = self.0.clone();
        m.update(&a.value);
        m.update(&a.nonce);
        let once = m.finalize().into_bytes();
        let mut m = keyed(&once, "mac");
        m.update(&[a.status]);
        m.verify_truncated_left(&a.mac).ok()?;
        Some(a.status ^ keyed(&once, "status").finalize().into_bytes()[0])
    }
}

/// 要求 1 件ぶんの、鍵の元といまの時刻 (worker が fetch ごとに作る。crate は時計も env も持たない)
#[derive(Clone)]
pub struct PhoneTenko {
    pub secret: Option<Secret>,
    pub now_ms: i64,
}

impl PhoneTenko {
    /// 鍵の元。無ければ 503
    pub fn secret(&self) -> Result<&Secret, StatusCode> {
        self.secret.as_ref().ok_or(StatusCode::SERVICE_UNAVAILABLE)
    }

    fn minute(&self) -> i64 {
        self.now_ms / MINUTE_MS
    }

    /// 署名の時刻 (unix 秒) が、いまに近いか
    pub fn is_recent(&self, at: i64) -> bool {
        (self.now_ms / 1000).abs_diff(at) <= SUPPORT_MAX_SKEW
    }
}

/// 携帯の答え 1 つ (画面が拡張から受けたもの。16 進は小文字)
#[derive(Debug, Deserialize)]
pub struct Answer {
    pub value: String,
    /// 届いたままの状態 (暗号化されている)
    pub status: u8,
    pub nonce: String,
    pub mac: String,
}

/// 答えに携帯を当てる。返すのは (答えの番号, 携帯の番号, 開いた後の状態)。
/// 通らなかった答えは黙って落とす (16 進の形が違う・値が古い・署名がどの携帯とも合わない)
pub fn match_answers(
    phone: &PhoneTenko,
    secret: &Secret,
    tenant_id: Uuid,
    answers: &[Answer],
    phone_ids: &[Uuid],
) -> Vec<(usize, usize, u8)> {
    let accepted: Vec<HmacSha256> = (0..ACCEPTED_COUNT)
        .map(|ago| secret.beacon(tenant_id, phone.minute() - ago))
        .collect();
    let keys: Vec<AnswerKey> = phone_ids
        .iter()
        .map(|id| secret.phone_key(tenant_id, *id).answers())
        .collect();
    let one = |a: &Answer| -> Option<(usize, u8)> {
        let raw = RawAnswer {
            value: from_hex(&a.value)?,
            status: a.status,
            nonce: from_hex(&a.nonce)?,
            mac: from_hex(&a.mac)?,
        };
        accepted
            .iter()
            .find(|m| (*m).clone().verify_truncated_left(&raw.value).is_ok())?;
        keys.iter()
            .enumerate()
            .find_map(|(phone, key)| Some((phone, key.open(&raw)?)))
    };
    answers
        .iter()
        .enumerate()
        .filter_map(|(i, a)| one(a).map(|(phone, status)| (i, phone, status)))
        .collect()
}

#[derive(Serialize)]
struct Value {
    value: String,
    from_ms: i64,
    until_ms: i64,
}

#[derive(Serialize)]
struct Values {
    now_ms: i64,
    values: Vec<Value>,
}

async fn values(
    State(phone): State<PhoneTenko>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
) -> Result<Response, StatusCode> {
    let secret = phone.secret()?;
    let values = (phone.minute()..phone.minute() + VALUES_COUNT)
        .map(|minute| Value {
            value: to_hex(&secret.beacon(tenant_id, minute).finalize().into_bytes()[..VALUE_LEN]),
            from_ms: minute * MINUTE_MS,
            until_ms: (minute + 1) * MINUTE_MS,
        })
        .collect();
    let body = Json(Values {
        now_ms: phone.now_ms,
        values,
    });
    Ok(([(header::CACHE_CONTROL, "no-store")], body).into_response())
}

pub const VALUES_PATH: &str = "/api/phone-tenko/values";

/// 鍵の元が要る口。worker は**この path の要求でだけ**共通の秘密を読む (ほかの口は、秘密が読めなくても動く。
/// 携帯の一覧と管理者の削除も要らない)
pub const SECRET_PATHS: &[&str] = &[
    VALUES_PATH,
    "/api/phone-tenko/verify",
    "/api/employee-phones/register-codes",
    "/api/employee-phones/claim",
    "/api/employee-phones/unregister",
    "/api/employee-phones/support",
    "/api/employee-phones/status",
];

/// 値の口だけの router。**DB につながない**ので、worker は接続の前にここへ分ける ([`VALUES_PATH`])
pub fn values_router() -> Router<PhoneTenko> {
    Router::new()
        .route(VALUES_PATH, get(values))
        .route_layer(middleware::from_fn(require_tenant_header))
}

#[cfg(test)]
mod tests {
    use super::*;

    const TENANT: Uuid = Uuid::from_u128(0x11111111_1111_1111_1111_111111111111);
    const PHONE: Uuid = Uuid::from_u128(0x22222222_2222_2222_2222_222222222222);

    fn key() -> PhoneKey {
        PhoneKey(std::array::from_fn(|i| i as u8))
    }

    /// 携帯のアプリと突き合わせる例 (別の実装 = python の hmac で計算した値)
    #[test]
    fn signatures_match_the_phone_app() {
        let raw = |status, mac| RawAnswer {
            value: from_hex("0011223344556677").unwrap(),
            status,
            nonce: from_hex("01020304").unwrap(),
            mac: from_hex(mac).unwrap(),
        };
        let mac = "735ad0bc00e602a5237cc45c";
        let answers = key().answers();
        assert_eq!(answers.open(&raw(0xaa, mac)), Some(0x5a));
        // 届いた状態が 1 ビットでも違う・別の携帯の鍵では通らない
        for bit in 0..8 {
            assert_eq!(answers.open(&raw(0xaa ^ (1 << bit), mac)), None);
        }
        assert_eq!(PhoneKey([0; 32]).answers().open(&raw(0xaa, mac)), None);
        // 状態が平文の古い形 (alc-phone-tenko-v1) の署名は受けない
        assert_eq!(answers.open(&raw(0x5a, "1a664f74fa377b48d065d762")), None);
        let mac =
            from_hex::<32>("48e4e7d6a0e66de279902dc829b345768f85bf0360546a4329448dda6aba60da")
                .unwrap();
        assert!(key().verify_unregister(TENANT, PHONE, &mac));
        let support =
            from_hex::<32>("31f90f622feddbba2ded87e9a0037831c4e1cb83ea3b9881bd4d9838842e54da")
                .unwrap();
        assert!(key().verify_support(TENANT, PHONE, 1_800_000_000, &support));
        assert!(!key().verify_support(TENANT, PHONE, 1_800_000_001, &support));
        assert!(!key().verify_support(PHONE, TENANT, 1_800_000_000, &support));
        assert!(!key().verify_support(TENANT, PHONE, 1_800_000_000, &support[..12]));
        let status =
            from_hex::<32>("719ba5aab960d46803d7f49a5fde5d1cb8a073bde78fb1ac950aa997933bc3a9")
                .unwrap();
        assert!(key().verify_status(TENANT, PHONE, 1_800_000_000, &status));
        assert!(!key().verify_status(TENANT, PHONE, 1_800_000_000, &support));
        // 長さの違う署名・入れ替えた id は通らない
        assert!(!key().verify_unregister(TENANT, PHONE, &mac[..12]));
        assert!(!key().verify_unregister(PHONE, TENANT, &mac));
    }

    /// 元は共通の秘密から 1 段導いたもので、共通の秘密そのものではない (期待値は python の hmac で計算)
    #[test]
    fn root_is_derived_from_the_shared_secret() {
        let shared = "phone-tenko-test-secret-32-bytes";
        let root = Secret::new(Some(shared.to_owned())).unwrap().0;
        assert_eq!(
            to_hex(&root),
            "a174f8f5fa5b7f92a63071eeee3699adde0a72d21556c47f9356ea354760548a"
        );
        assert_ne!(root.as_slice(), shared.as_bytes());
    }

    #[test]
    fn derived_values_are_pinned() {
        let secret = Secret::new(Some("phone-tenko-test-secret-32-bytes".to_owned())).unwrap();
        assert_eq!(
            to_hex(&secret.phone_key(TENANT, PHONE).0),
            "3a01bf19c31f174ba753826fb47fbd160e0bca4f9f2b47811f84fb0cff0ef62b"
        );
        // 期待値は python の hmac で計算。携帯か会社が違えば違う
        assert_eq!(secret.handle(TENANT, PHONE), "954cd53c8ab224b8");
        assert_ne!(secret.handle(TENANT, TENANT), "954cd53c8ab224b8");
        assert_ne!(secret.handle(PHONE, PHONE), "954cd53c8ab224b8");
        let beacon = secret.beacon(TENANT, 30_000_000).finalize().into_bytes();
        assert_eq!(to_hex(&beacon[..8]), "41de9ea801275db8");
    }

    #[test]
    fn short_secret_is_no_secret() {
        assert!(Secret::new(None).is_none());
        assert!(Secret::new(Some(String::new())).is_none());
        assert!(Secret::new(Some("x".repeat(MIN_SECRET_LEN - 1))).is_none());
        assert!(Secret::new(Some("x".repeat(MIN_SECRET_LEN))).is_some());
    }

    #[test]
    fn hex_is_lowercase_and_exact() {
        assert_eq!(from_hex::<2>("0aff"), Some([0x0a, 0xff]));
        for bad in ["0aFF", "0af", "0aff0", "0afg", "", "あ1"] {
            assert_eq!(from_hex::<2>(bad), None, "{bad}");
        }
    }
}
