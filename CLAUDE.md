# alc-people-worker

社員・タイムカードの Worker `alc-people` (Refs ippoan/rust-alc-api#680)。rust-alc-api の `crates/alc-misc` の
timecard (W4d-a)・employees (W4d-b)・端末の測定の取り込み `hub/measurements` (W6a) を移す先で、path・method・JSON の形・status は rust と同じ
(alc-app・運行管理者席・tc-ohishi のカード同期がそのまま使う)。口は `/api/timecard/...` (`crates/people/src/timecard.rs`) と `/api/employees/...` (`employees.rs`)、`/api/hub/measurements` (`hub.rs`)、
携帯で点呼の `/api/employee-phones...`・`/api/phone-tenko/...` (`employee_phones.rs`・`phone_tenko.rs`。rust に無い新しい口。Refs ippoan/alc-app#1237)。
直下 = Worker (wasm 専用)、`crates/people/` = 口・SQL。

**呼び手は auth-worker の Service Binding だけ** (auth-worker が JWT / 端末の鍵 / RPC を検証し `X-Tenant-ID`・`X-Device-Dev` を
付け直す。この Worker は認証しない)。auth-worker の振り分け (`ALC_BINDING_ROUTES`) は別の PR。

## コマンド
```bash
bash scripts/check-exposure.sh && bash scripts/check-exposure-test.sh
cargo fmt --all --check && cargo clippy --workspace --all-targets -- -D warnings
cargo clippy --target wasm32-unknown-unknown --release -- -D warnings
bash scripts/fetch-migrations.sh   # 版は scripts/ALC_MIGRATIONS_REV
PEOPLE_TEST_ADMIN_DATABASE_URL=postgresql://postgres:<pw>@127.0.0.1:<port>/postgres cargo test --workspace
worker-build --release && npx wrangler@4.144.0 deploy --dry-run
```
DB テストは使い捨ての postgres:17 へ。URL が無ければ失敗 (skip しない)。接続ロールは `alc_api_rt`。

## 規範
- 公開範囲を弱めない: 本番・staging とも Service Binding だけ (どの env も `workers_dev`/`preview_urls` = false、route 無し)。
  Hyperdrive (`PEOPLE_HYPERDRIVE`) は本番だけ。`wrangler.toml` の表の順を変えない (新しい表は placement より後)。
- **ログ・エラー応答は固定の語だけ。** エラーの文 (`{e}`)・tenant_id・名前・card_id を出さない。
  DB の失敗は `people: <段> failed: db (<kind>)`。応答の本文は rust と同じ (多くは空、一括の 2 口は文字列)。
- **card_id の正規化は `timecard::normalize_card_id` の 1 か所** (打刻の一覧の SQL の `lower(replace(btrim(..), ':', ''))` と
  同じ規則。片方だけ変えると照合が静かに外れる)。カードの照会 (`/timecard/cards/lookup`) に書き込みを足さない。
- dev端末の要求 (`X-Device-Dev: 1`) は打刻の一覧・CSV と測定の取り込み・一覧で `app.device_dev` を立てる (`hub_measurements` 等の RLS。取り込みは列 `is_dev` の既定値で入る)。試験記録 (`kind = "test"`) は dev の軸だけ。
- 打刻 (`kind = "timecard"`) は取り込みの時点でカードを社員に解決し、payload の `employee_id` に凍結する (`hub::freeze_employee_ids`。照合はカードの照会と同じ SQL。端末の申告の `employee_id` は kind を問わず捨てる。解決できなくても行は入れる)。payload が載せた測定の id は、同じ tenant・軸の測定が在るときだけ列 `measurement_id` (外部キー) にも書く (打刻は凍結した社員の測定に限る。体温・血圧・アルコールは点呼のセッションの中の記録に限り、社員は照合しない = `hub::measurement_link`) (`hub::sql::INSERT` のサブクエリ。無い id で外部キー違反にしてバッチごと落とさない)。打刻の一覧・CSV はこの列で測定と点呼に結ぶ (payload の文字列では結ばない)。kind の allowlist に無い kind は 400 で端末が再送し続けるので、**新しい kind は端末より先に `hub::HUB_MEASUREMENT_KINDS` へ**。
- 社員の一括取り込み (`bulk-by-code`) は、保留中のカード (timecard の一括取り込みが入れた `employee_id IS NULL` の行) を
  **同じ transaction で**結ぶ (`employees::sql::LINK_PENDING_CARDS`)。社員が居る経路すべてで結ぶ。照会の口 (`/employees/lookup`) に書き込みを足さない。
- 携帯で点呼: 携帯の鍵は共通の秘密 `INTERNAL_SHARED_SECRET` (Secrets Store、本番だけの binding。無い・読めない・32 バイト未満は 503) から 1 段導いた元で要求ごとに作り、DB にもメモリにも残さない。登録の削除は行の DELETE で、
  検算 (`verify`) は毎回 DB から読む (キャッシュを足すと、消した携帯で点呼が進む)。署名の作りは携帯のアプリ (ippoan/AlcoholChecker) と対で、片方だけ変えない。
  秘密を読むのは `phone_tenko::SECRET_PATHS` の口だけ (ほかの口を、秘密の読み取りの失敗に巻き込まない)。共通の秘密を替えると、登録済みの携帯は全部登録し直しになる。
  携帯の中の交通系 IC は登録の行に印 (`companion_card_hash`) で覚える。書くのは検算に `card_id` を添えたときだけで、照会 (`/timecard/cards/lookup`) は台帳に無いと分かった後に読むだけ (404 の本文 `{"phone_card":true}`)。登録を消せば普通のカードに戻る。
  会社なしの口 (`employee_phones::public_router`) は claim と unregister の 2 本だけ。`/api/phone-tenko/values` は `src/lib.rs` が DB の接続の前で分ける。
- role は見ない (rust も `X-Tenant-ID` だけ)。**例外は携帯の登録の管理者の 3 本 (`employee_phones::require_admin`、`X-User-Role: admin` だけ)。**端末の鍵で社員を作れるのは点検用の 1 人 (`POST /employees/inspection`、社員番号・名前は固定) だけ。この口に body を受けさせない。
- DB は `PgClient::tenant_tx` + `query_typed` 系だけ。名前付き prepared statement 禁止。Row を tx の外へ出さない。
  WHERE に tenant_id も明示する。SQL の意味は rust の repo と同じにする。`dry_run` は SAVEPOINT へ戻して書かない。
- `coverage_100.toml` の登録を外さない。CI の本数 (lib 20・timecard_db 11・employees_db 11・hub_db 10・employee_phones_db 10) はテストを足したら上げる。
- public repo: ホスト名・tenant UUID・個人情報を書かない。`v*` タグ = 本番 (Tag Release 手動)。
- kit の rev は直下 `Cargo.toml` の 1 か所 (alc-records-worker と同じ rev)。
