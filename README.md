# reqwest-toolkit

`reqwest` の上に、**1 つの REST API を叩き続けるクライアント**を載せたライブラリです。版、待ち方、間隔、認証の持ち方を 1 か所にまとめ、呼ぶ側は「何を返すか」だけを扱います。

```rust
use reqwest_toolkit::{Client, Error};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Error> {
    let mut client = Client::builder()
        .base_url("https://api.example.test/api/1")
        .cookie("auth=...")
        .build();
    let me: serde_json::Value = client.get("/users/me").send().await?.json()?;
    println!("{}", me["displayName"]);
    Ok(())
}
```

## 何をするか

| 機能 | 既定 | 変え方 |
|---|---|---|
| ベース URL | なし(無いと相対パスは送れない) | `ClientBuilder::base_url` |
| `User-Agent` | `reqwest-toolkit/<version>` | `ClientBuilder::user_agent` |
| `Cookie` | なし(呼び出し元が渡すセッション Cookie) | `ClientBuilder::cookie`、`Client::set_cookie` / `clear_cookie` |
| サーバーが返した Cookie | 保持する(host・path・`Secure`・期限つき) | `Client::cookies` / `clear_cookies` |
| 毎回付けるヘッダ | なし(ベース URL と同じ origin にだけ) | `ClientBuilder::header`、`Client::set_header` |
| ホストごとのヘッダ | なし | `ClientBuilder::header_for(パターン, 名前, 値)` |
| 接続 / 読み取りのタイムアウト | 30 秒 / 60 秒 | `connect_timeout` / `read_timeout`(どちらも `None` で無効) |
| 429(レート制限) | 待たない(その場で `Error::Api(429)`)。`rate_limit_wait` を入れると `Retry-After`(余裕 `retry_after_margin`、上限 `retry_after_max`)または `rate_limit_wait` を待ち、`rate_limit_tries` 回まで | `RetryPolicy::{rate_limit_wait, rate_limit_tries, retry_after_margin, retry_after_max}` |
| 5xx・通信の失敗 | 間隔ゼロで 3 回まで(待たずに送り直す)。`base_delay` を入れるとそこから指数バックオフ | `RetryPolicy::{max_attempts, base_delay, max_delay, jitter}` |
| 401(セッション切れ) | フックがあれば 1 度だけ実行 | `ClientBuilder::unauthorized`(呼び出し元に任せる)/ `on_unauthorized_for`(URL のパターンを限定) |
| リクエストの間隔 | 無効 | `Waits` の `interval`(`RequestInterval::new`)。`ClientBuilder::rules` / `Client::rules_mut` で規則ごとに決めます |
| 待ち時間の計測 | 実時間 | `ClientBuilder::clock`(テスト用の時計に差し替えられる) |
| 待ちの通知 | `eprintln!` | `ClientBuilder::notifier` |
| プロキシ | なし(feature `system-proxy` が OS と環境変数のプロキシを読む) | `ClientBuilder::proxy` / `proxy_opt` |
| リダイレクト | 追わない(3xx は `Error::Api`) | `ClientBuilder::redirect(Redirect::Follow { limit })` |

- リダイレクトは既定では追いません(`Cookie` とヘッダが別ホストへ移らないように)。3xx は `Error::Api` です。`Redirect::Follow { limit }` を入れたときだけ追い、答えは最後の 1 つ、`Response::url()` がその URL です
- 呼び出し元の `Cookie` と、`header(..)` で付けたヘッダは**ベース URL と同一 origin** にだけ送ります(`same_origin`: スキーム・ホスト・ポート)。`User-Agent` だけは既定で全ホストへ乗ります(下の表)
- **サーバーが返した Cookie**(`Set-Cookie`)は、その応答が何であれ(2xx、429、途中のリダイレクト)クライアントが保持し、合う URL にだけ送り返します。ホスト・`Path`・`Secure`・`Expires`/`Max-Age` を見て、`Domain` が無ければ host-only、IP アドレスのホストは完全一致だけ(`Domain=0.0.1` が `10.0.0.1` に渡ることはありません)、`__Host-`/`__Secure-` の約束は破りません。`Expires` は RFC 6265 の 1601–9999 年だけを読みます。保持しているのは `Client::cookies()`、捨てるのは `Client::clear_cookies()` です(ディスクには書きません)
- 待ちはすべて `Clock` を通すので、テストは実時間を待たずにリトライ・429・間隔を確かめられます(`tests/http.rs` は `TcpListener` 相手にそれをやっています)
- 401 が同時に何本も来ても、**ログインは 1 回**です。最初のリクエストがフックを実行し、その間に 401 になったリクエストは待って、新しい Cookie で送り直します(`generation` で判定)。フックが失敗した場合、そのエラーはフックを実行したリクエストの呼び出し元に返り、待っていたリクエストは順にフックを試します

## 401 を誰が扱うか

クライアントの初期化時に選びます。

```rust
use reqwest_toolkit::{Client, Unauthorized};

// 1. クライアントがログインする: 401 でフックを 1 度だけ実行し、送り直す
let client = Client::builder()
    .base_url("https://api.example.test")
    .on_unauthorized_for(["https://api.example.test/*"], |client| Box::pin(async move {
        // ここでログインし、client.set_cookie(...) する
        Ok(())
    }))
    .expect("a pattern")
    .build();

// 2. 呼び出し元がログインする: フックは実行せず、401 は Error::Unauthorized で返る
let client = Client::builder()
    .base_url("https://api.example.test")
    .unauthorized(Unauthorized::Caller)
    .build();
```

- `Unauthorized::Hook`(既定): フックが設定されていて**その URL が対象**なら、リクエスト 1 回につき 1 度だけ実行し、送り直します。当てはまらない 401 は `Error::Unauthorized` です
- `Unauthorized::Caller`: フックを設定していても実行せず、すべての 401 を `Error::Unauthorized` で返します。呼び出し元がログインして投げ直す使い方
- **URL の限定**: `on_unauthorized_for(["https://api.example.test/*"], hook)` のように、**URL 全体**に当てるパターンを書きます(`Result` を返すので `?` か `expect` で受けます)
  - `*` は「何文字でも」で、`/` も `?` も飲み込みます。それ以外はそのまま一致します
  - `"*"` — 全部(=`on_unauthorized`)
  - `"https://api.example.test/*"` — そのホストの API だけ。`"https://api.example.test/1/*"` なら更に狭く、`"https://*.vrchat.cloud/*"` ならそのサブドメイン(`"https://vrchat.cloud/*"` はドメイン自身)。どれも `https` かつポート無しに固定なので、`http://` や別ポートも受けたいときは `"*vrchat.cloud*"` を使います(下の注意のとおり、別のホストにも当たります)
  - パターンは URL の文字列で、ホストの検査ではありません。`*` は `.` も `/` も `?` も飲み込むので、`"*vrchat.cloud*"` は `https://vrchat.cloud.evil.test/` や `https://evil.test/?next=vrchat.cloud` にも当たります。**ホスト部分に `*` を使ったパターンも同じです**: `"https://*.vrchat.cloud/*"` は `https://evil.test/.vrchat.cloud/1` にも当たります(`*` が `/` を越えてパスまで飲み込むため)。ホストを限定したいときは、`*` をホストに入れず、`"https://api.vrchat.cloud/*"` のようにスキームとホストを字面で固定したパターンをホストごとに列挙してください
  - 空文字や空白だけのパターンは `Error::Pattern` になります(何も指さないフックは書いた人の意図ではないため)
  - ホスト直後に `*` を置くのは罠です: `"https://api.example.test*"` は `https://api.example.testmalware.lol/` にも当たります。そもそも送る URL はパスが空でも `/` を持つ(`https://api.example.test` を送ると `https://api.example.test/` になる)ので、`"<scheme>://<host>/*"` だけで十分です
  - URL は送るそのままの文字列と比べます(ホストの大文字と小文字は区別しません、というのは URL の書き方の話で、パターンは字面どおり)
- フックが無い場合、**対象外の URL** が 401 を返した場合は、`Error::Unauthorized` で呼び出し元に返ります(クライアントはログインしません)
- 401 が同時に何本も来ても、**ログインは 1 回**です(下の「何をするか」の記述と同じ)。フック自身が出すリクエストの 401 は `Error::Unauthorized` になり、フックには戻りません

## どの URL で待つか

待ちは**パターンごと**に決めます(`Rules`)。URL は、**もっとも詳しく書かれたパターン**の設定で送られます(Cloudflare のルートと同じ考え方で、書いた順は関係ありません)。どのパターンにも当たらない URL は、待たずに送られます。

```rust
use std::time::Duration;
use reqwest_toolkit::{RequestInterval, RetryPolicy, Rules, Waits};

# fn build() -> Result<(), reqwest_toolkit::PatternError> {
let rules = Rules::nothing()
    // API は 1 秒間隔。5xx は 0.5 秒から倍々で 30 秒まで、3 回まで
    .rule(
        "https://api.vrchat.cloud/*",
        Waits::waited(
            RequestInterval::new(Duration::from_secs(1)),
            RetryPolicy {
                max_attempts: 3,
                base_delay: Duration::from_millis(500),
                max_delay: Duration::from_secs(30),
                multiplier: 2.0,
                jitter: true,
                ..RetryPolicy::new()
            },
        ),
    )?
    // ポーリングする 1 本だけは、待たずにすぐ送る(より詳しいのでこちらが勝つ)
    .rule("https://api.vrchat.cloud/api/1/status", Waits::none())?
    // ファイル置き場は間隔なし、失敗したら 2 秒あけて 5 回まで
    .rule(
        "https://files.vrchat.cloud/*",
        Waits::waited(
            RequestInterval::new(Duration::from_millis(0)),
            RetryPolicy {
                max_attempts: 5,
                base_delay: Duration::from_secs(2),
                max_delay: Duration::from_secs(2),
                ..RetryPolicy::new()
            },
        ),
    )?
    // それ以外の URL(別の API へ投げるものなど)は待たない
    .fallback(Waits::none());

let client = reqwest_toolkit::Client::builder()
    .base_url("https://api.vrchat.cloud")
    .rules(rules)
    .build()?;
# Ok(())
# }
```

- **詳しさ**は「パターンのうち、`*` でない文字の数」。`https://a.test/api/1/status`(27)> `https://a.test/api/*`(19)> `https://a.test/*`(15)> `"*"`(0)。同じ詳しさなら先に書いた方が勝ちます
- `"*"` は必ずいちばん詳しくないので、どこに書いても最後の受け皿になります(`fallback(..)` で置き換え・追加)
- 429 は `Retry-After` を読み、`retry_after_margin`(既定 0 秒)を足した時間だけ待ちます。余裕を持たせたいときだけ `RetryPolicy { retry_after_margin: Duration::from_secs(5), .. }` と書きます
- どのパターンにも当たらない URL は、間隔の記録にも残りません(自由な URL を 1 回送っても、待つ側の間隔を押し広げない)
- どこにも当たらない URL でも、5xx の再送は既定の方針(待ち時間 0、3 回)で行います

## リダイレクト・プロキシ・ヘッダの範囲

1 つの API を叩くだけなら要りませんが、同じクレートでスクレイプのような「多数のホストへ 1 つの `User-Agent` で行く」クライアントを書くときのための仕組みです。

```rust
use reqwest_toolkit::{Client, Redirect};

let client = Client::builder()
    .base_url("https://api.example.test")
    .user_agent("my-scraper/1.0")          // 既定で全ホストへ(`*` と同じ)
    .header("X-Client-Version", "7")       // これは base_url の origin にだけ
    .header_for(["*"], "Accept-Language", "ja")
    .expect("a pattern")                   // 全ホストへ
    .header_for(["https://a.example.test/*"], "X-Api-Key", "...")
    .expect("a pattern")                   // a.example.test にだけ
    .redirect(Redirect::Follow { limit: 5 })
    .proxy("http://127.0.0.1:8080")        // すべてのリクエストがこのプロキシを通る
    .cookie("auth=...")                    // これは base_url の origin にだけ乗る
    .build();
```

- **`header_for(パターン, 名前, 値)`** — ヘッダを URL のパターンで範囲分けします。パターンは `Rules` と同じ書き方(`*` がワイルドカード、`urlpattern`)で、`["*"]` が「どのホストにも」、`["https://a.example.test/*"]` が「その API にだけ」です。どのパターンにも当たらない URL には付きません。パターンが空文字・空のリスト・URL のパターンとして読めないときは `build()` ではなくその場で `Error::Pattern` / `Error::PatternInvalid` を返します
  - `header(..)`(パターンなし)は今まで通りベース URL と同じ origin にだけ乗ります。`User-Agent` の既定は全ホストへ乗ります(スクレイプ側がそれを前提にしているため、`["*"]` で入れたのと同じ扱い)
- **`Redirect::Follow { limit }`** — `limit` 回までリダイレクトを追い、最後の応答を返します(`Response::url()` が最後の URL、`Response::status` はその応答のもの)。超過は `Error::Transport`(`redirected ... times`)。既定は `Redirect::None` で、3xx は `Error::Api` です
  - 各ホップはクライアント自身が組み直すので、**別ホストへ渡るときは `Cookie` もビルダーのヘッダも、そのリクエストだけの `Request::header(..)` も付きません**(reqwest の追従は `Authorization` と `Cookie` しか落とさず、こちらのヘッダは次のホストへ運んでしまうため使っていません)。ただし**サーバーが返した Cookie** は保持され、そのホストに合えば次のホップで送ります(ブラウザと同じ)
  - `303`(と `POST` に答えた `301`/`302`)は `GET` になり、本文は捨てます。`307`/`308` はメソッドと本文をそのまま送ります。本文がストリーム(`body_stream`)のときは作り直せないので `307`/`308` は追わず、その応答を結果にします
- **`proxy(..)` / `proxy_opt(..)`** — `reqwest::Proxy::all` でクライアントの全リクエストを通します(`system-proxy` が読む OS・環境変数のプロキシは使われなくなります)。`proxy_opt(None)` は何もしません。URL として読めないプロキシで `build()` は**パニックしません**: プロキシ無しで動き、そのことを notifier に言います(プロキシの URL 自体は、認証情報を含みうるので通知に載せません)

## 転送まわり

既定(`default`)で有効なもの:

- **HTTPS(必須)** — `rustls-tls`(webpki の組み込みルート)+ `rustls-tls-native-roots`(OS のシステム証明書)。この 2 つがこのクレートの最低要件です
- **HTTP/2** — `http2`
- **応答の圧縮** — `gzip` / `brotli` / `deflate` / `zstd`(要求に `Accept-Encoding` を付け、受け取った本文は復号される)
- **プロキシ** — `system-proxy`(環境変数 `HTTP(S)_PROXY` / `ALL_PROXY` / `NO_PROXY` を読む)
- **macOS のシステム設定** — `macos-system-configuration`(「システム設定」アプリのプロキシと証明書を読む。macOS 以外では何もしない)

`charset` は既定に入れていません。本文は `body()`(バイト列)で受け、テキスト化は自前(`String::from_utf8_lossy`)なので、reqwest の `text()` を通る経路がないためです(`Response::inner()` を `text()` するなら付けてください)。

reqwest の残りの機能は、名前をそのまま使って選べます(`default-features = false` にして必要なものだけでも可)。

| feature | 何ができる |
|---|---|
| `stream` | `Request::send_stream()` で応答の本文を逐次読む(`StreamResponse::chunk`。受け取った分だけメモリに載る)と、`Request::body_stream()` で要求の本文を逐次送る |
| `multipart` | `Request::multipart` |
| `cookies` | reqwest 自身のクッキー保管庫(このクレートは `Set-Cookie` を自前で読み、`Cookie` ヘッダも自前で付けるので不要) |
| `json` | `Request::json`(このクレートは自前で `serde_json` を使うので不要) |
| `socks` | SOCKS プロキシ |
| `system-proxy` | 環境変数と OS のプロキシ設定を読む |
| `hickory-dns` | 非同期 DNS |
| `native-tls` / `native-tls-alpn` / `native-tls-vendored` / `default-tls` | TLS を OS の実装に任せる(OpenSSL / SChannel) |
| `macos-system-configuration` | macOS のシステム設定(プロキシ・証明書)を読む |
| `charset` | `Response::text()` が `Content-Type` の文字コードを見る(このクレートは使わない) |
| `trust-dns` | `hickory-dns` の旧名 |
| `rustls-tls-*-no-provider` | 暗号実装を自分で選ぶ rustls |
| `rustls-tls-webpki-roots` / `rustls-tls-manual-roots` / `rustls-tls-native-roots` | rustls のルート証明書の選び方(単独で使う場合) |
| `blocking` | 同期版の `reqwest::blocking`(このクレートは async 専用) |

`http3` は転送していません。reqwest の `http3` は `RUSTFLAGS=--cfg reqwest_unstable` でのビルドが必要で、ライブラリからは要求できないためです。

## 本文を少しずつ受け取る(`stream`)

ダウンロードの進捗を見たい、といったときは `send_stream` を使います(応答は全部読まずに返る)。

```rust
let mut answer = client.get("/file").send_stream().await?;
println!("{:?} bytes", answer.content_length());
while let Some(chunk) = answer.chunk().await? {
    file.write_all(&chunk)?;   // 受け取った分だけ書く
}
```

- 待ち時間の規則(間隔・429 待ち・5xx と通信エラーの後退)と 401 のフックは「応答の頭」に効きます。2xx が届いた後の本文は利用者のもので、途中で切れても再送しません(`Error::Transport`)
- 2xx 以外は、本文を読んで `Error::Api`(`401` でフックが扱わないものは `Error::Unauthorized`)にして返します
- `max_delay` が 0 のときは「上限なし」として扱います(`base_delay` だけ設定しても効くように)
- 使うには `features = ["stream"]` を有効にします

## 本文を少しずつ送る(`stream`)

送る本文がメモリに載らないほど大きいときは、`body_stream` にストリームを渡します。溜めずに、出てきた分から順に送ります(HTTP/1.1 では長さが決まらないので `Content-Length` は付かず、`Transfer-Encoding: chunked` になります)。

```rust
let chunks: impl Stream<Item = Result<bytes::Bytes, E>> + Send + 'static = file_chunks();
client
    .put("/upload")
    .header("Content-Type", "application/octet-stream")
    .body_stream(chunks)
    .send()
    .await?;
```

- **このリクエストは 1 回しか送りません。** 本文は書いた端から消えるので作り直せません。`Rules` の設定に関係なく、5xx の後退・429 の待ち直し・401 のフック後の再送はせず、最初の応答がそのまま結果になります(2xx 以外は `Error::Api`、フックが扱わない 401 は `Error::Unauthorized`)
- 間隔(`RequestInterval`)の待ちだけは本文を必要としないので、いつもどおり効きます
- 再試行が要るなら、本文の出どころ(ファイル、元のストリーム)を試行ごとに開き直し、`body_stream` を毎回呼びます。それをしない再試行は本文が二度目に空になるだけです
- 使うには `features = ["stream"]` を有効にします(無効だと `body_stream` は存在しません。`cargo build --no-default-features` はそのまま通ります)

## 使っている側

- [`vrchat-toolkit`](https://github.com/NaeCqde/vrchat-toolkit) — `crates/vrchat-toolkit-api` がこのクレートの薄い層(VRChat のベース URL と `User-Agent`、既定の待ち時間)です

## ビルド

```sh
cargo test                                  # 単体 29 件 + 統合 39 件 + doc 3 件
cargo test --features stream                # 単体 30 件 + 統合 49 件 + doc 4 件
cargo clippy --all-targets -- -D warnings
cargo clippy --all-targets --features stream -- -D warnings
cargo clippy --all-targets --no-default-features -- -D warnings
```

MIT。
