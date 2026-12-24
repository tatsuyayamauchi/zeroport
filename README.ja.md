# zeroport

[English](README.md) | 日本語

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

サーバーが 1 つだけなら、`zeroport.Listen(0)` が返すリスナーの `DialContext` で直接つなげます。

## bufconn との違い

`google.golang.org/grpc/test/bufconn`（v1.86.0 で確認）では、解除したはずの期限が後から効くことがあります。`net/http` は keep-alive のリクエストの合間に期限の設定と解除をするため、リクエストのコンテキストが理由なくキャンセルされることがあり、テストがときどき失敗する原因になります。zeroport は、古いタイマーを無視します。

HTTP のハンドラーを 1 つテストするだけなら、`httptest.NewTestServer`（Go 1.27）で足りるかもしれません。

## 注意点

- zeroport は、テストとプロセス内の通信のためのものです。接続は暗号化も認証もされず、`Network` や `Listener` を持つコードなら誰でもつなげるので、セキュリティの境界には使わないでください。
- `Dial` は、サーバーが `Accept` を呼ぶまで待ちます。
- リスナーを閉じても、受け付け済みの接続は閉じません（TCP と同じ）。
- `RemoteAddr` は IP アドレスではなく、`client-1` のような名前です。そこからクライアントの IP を求める処理（Echo の `RealIP` など）は、空文字列を返します。
- バッファーサイズは上限で、最初に確保する量ではありません。接続のバッファーは、書き込まれたデータに応じて広がり、接続を閉じると解放されます。

## 開発

```sh
go test -race ./...
(cd integration && go test -race ./...)
```

## ライセンス

MIT
