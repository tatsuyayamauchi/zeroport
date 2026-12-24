# zeroport

English | [日本語](README.ja.md)

In-memory `net.Listener` and `net.Conn` for Go. Run clients and servers in one process without opening a port.

- Works with anything that takes a `net.Listener`: `net/http`, Echo, Gin, fasthttp, gRPC, TLS
- Connect several services by name in one test
- Works inside `testing/synctest`
- No dependencies outside the standard library

Requires Go 1.27 or later.

## Usage

```go
network := zeroport.NewNetwork(0) // 0 = default buffer size (64 KiB)
l, err := network.Listen("api")

// Pick the one for your server.
go http.Serve(l, handler)                       // net/http
go echo.StartConfig{Listener: l}.Start(ctx, e)  // Echo v5
go engine.RunListener(l)                        // Gin

client := &http.Client{Transport: &http.Transport{DialContext: network.DialContext}}
res, err := client.Get("http://api/")
```

gRPC:

```go
conn, err := grpc.NewClient("passthrough:///api",
	grpc.WithTransportCredentials(insecure.NewCredentials()),
	grpc.WithContextDialer(func(ctx context.Context, addr string) (net.Conn, error) {
		return network.DialContext(ctx, "", addr)
	}))
```

For a single server, `zeroport.Listen(0)` returns a listener with its own `DialContext`.

## Why not bufconn?

In `google.golang.org/grpc/test/bufconn` (checked at v1.86.0), a deadline can fire after it was cleared. `net/http` sets and clears a deadline between keep-alive requests, so request contexts are sometimes canceled for no reason, which shows up as flaky tests. zeroport ignores stale timers.

If you only test one HTTP handler, `httptest.NewTestServer` (Go 1.27) may be all you need.

## Notes

- zeroport is for tests and in-process communication. Connections are not encrypted or authenticated: any code that holds the `Network` or `Listener` can connect, so do not use it as a security boundary.
- `Dial` blocks until the server calls `Accept`.
- Closing a listener does not close accepted connections, as with TCP.
- `RemoteAddr` is a name such as `client-1`, not an IP address, so code that derives a client IP from it (for example Echo's `RealIP`) gets an empty string.
- The buffer size is a limit, not an up-front allocation: a connection's buffers grow as data is written and are freed when it is closed.

## Development

```sh
go test -race ./...
(cd integration && go test -race ./...)
```

## License

MIT
