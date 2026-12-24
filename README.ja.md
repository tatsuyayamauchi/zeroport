# zeroport

[English](README.md) | 日本語

[![CI](https://github.com/tatsuyayamauchi/zeroport/actions/workflows/ci.yml/badge.svg)](https://github.com/tatsuyayamauchi/zeroport/actions/workflows/ci.yml)

Go のインメモリの `net.Listener` と `net.Conn` です。ポートを開かずに、1 つのプロセスの中でクライアントとサーバーを動かせます。

- `net.Listener` を受け取るものなら何でも使えます（`net/http`、Echo、Gin、fasthttp、gRPC、TLS）
- 1 つのテストの中で、複数のサービスを名前でつなげます
- `testing/synctest` の中でも動きます
- 標準ライブラリ以外に依存しません

Go 1.27 以上が必要です。

## 使い方

```go
network := zeroport.NewNetwork(0) // 0 は既定のバッファーサイズ（64 KiB）
l, err := network.Listen("api")

// 使うサーバーに合わせて、どれか 1 つ
go http.Serve(l, handler)                       // net/http
go echo.StartConfig{Listener: l}.Start(ctx, e)  // Echo v5
go engine.RunListener(l)                        // Gin

client := &http.Client{Transport: &http.Transport{DialContext: network.DialContext}}
res, err := client.Get("http://api/")
```

gRPC の場合:

```go
conn, err := grpc.NewClient("passthrough:///api",
	grpc.WithTransportCredentials(insecure.NewCredentials()),
	grpc.WithContextDialer(func(ctx context.Context, addr string) (net.Conn, error) {
		return network.DialContext(ctx, "", addr)
	}))
```

サーバーが 1 つだけなら `Network` は不要です。`zeroport.Listen(0)` が返すリスナーの `DialContext` も、そのまま `http.Transport` に渡せます。

## bufconn との違い

`google.golang.org/grpc/test/bufconn`（v1.86.0 で確認）では、解除したはずの期限が後から効くことがあります。`net/http` は keep-alive のリクエストの合間に期限の設定と解除をするため、リクエストのコンテキストが理由なくキャンセルされることがあり、テストがときどき失敗する原因になります。zeroport は、古いタイマーを無視します。

HTTP のハンドラーを 1 つテストするだけなら、`httptest.NewTestServer`（Go 1.27）で足りるかもしれません。

## 性能

`net/http` のクライアントとサーバーで測った、HTTP の 1 リクエストあたりの時間です（単位はマイクロ秒、6 回の中央値、Go 1.27.5）。

| | macOS・TCP | macOS・zeroport | Linux・TCP | Linux・zeroport |
|---|---:|---:|---:|---:|
| 接続を使い回すリクエスト | 69.1 | 11.3 | 15.8 | 8.9 |
| 毎回つなぎ直すリクエスト | 1,009 | 25.2 | 54.2 | 20.4 |
| 1 MiB のダウンロード | 236 | 90 | 169 | 69 |
| 1 MiB のアップロード | 825 | 131 | 178 | 92 |

TCP は `127.0.0.1` のループバックです。macOS は Apple M2（macOS 27.3）、Linux は同じマシンの Docker の VM（2 CPU、arm64）で測りました。ダウンロードを除くと、ループバックの TCP が遅い macOS のほうが、差はずっと大きく出ます。

このベンチマークのハンドラーはほとんど何もしないため、数値の大半は通信と `net/http` の処理にかかる時間です。データベースへの問い合わせなど、ほかの処理もするテストでは、時間の大半がそちらにかかります。そのため、テスト全体がこの比率で速くなるわけではなく、まったく変わらないこともあります。

再現するには、次のコマンドを実行します。

```sh
go test -run '^$' -bench . -benchtime 0.25s -count 6
```

## 注意点

- zeroport は、テストとプロセス内の通信のためのものです。接続は暗号化も認証もされず、`Network` や `Listener` を持つコードなら誰でもつなげるので、セキュリティの境界には使わないでください。
- TCP と同じく、サーバーが `Accept` を呼ぶ前でも接続できます。その名前のリスナーがなければ、すぐに `ErrConnRefused` を返すので、先に `Listen` を呼んでください。
- `testing/synctest` の中で使うときは、テストの関数を抜ける前にすべて終了させてください（`net/http` なら `Transport.CloseIdleConnections` と `Server.Close`）。待機中の goroutine が残っていると、synctest が panic します。
- リスナーを閉じても、受け付け済みの接続は閉じません（TCP と同じ）。まだ受け付けていない接続は閉じます。
- リスナーのアドレスは、その名前です。クライアントには `192.0.2.1:10001` のような架空のアドレス（文書用に予約された範囲）が付くので、クライアントの IP を読む処理も動きます。
- バッファーサイズは上限で、最初に確保する量ではありません。接続のバッファーは、書き込まれたデータに応じて広がります。途中で縮むことはなく、両端を閉じると解放されます。

## 開発

```sh
go test -race ./...
(cd integration && go test -race ./...)
```

## ライセンス

MIT
