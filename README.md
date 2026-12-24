# zeroport

English | [日本語](README.ja.md)

[![CI](https://github.com/tatsuyayamauchi/zeroport/actions/workflows/ci.yml/badge.svg)](https://github.com/tatsuyayamauchi/zeroport/actions/workflows/ci.yml)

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

For a single server, skip the network: `zeroport.Listen(0)` returns a listener whose `DialContext` fits `http.Transport` too.

## Why not bufconn?

In `google.golang.org/grpc/test/bufconn` (checked at v1.86.0), a deadline can fire after it was cleared. `net/http` sets and clears a deadline between keep-alive requests, so request contexts are sometimes canceled for no reason, which shows up as flaky tests. zeroport ignores stale timers.

If you only test one HTTP handler, `httptest.NewTestServer` (Go 1.27) may be all you need.

## Performance

Time per HTTP request with a `net/http` client and server, in microseconds (median of 6 runs, Go 1.27.5):

| | macOS, TCP | macOS, zeroport | Linux, TCP | Linux, zeroport |
|---|---:|---:|---:|---:|
| Request on a reused connection | 69.1 | 11.3 | 15.8 | 8.9 |
| Request on a new connection | 1,009 | 25.2 | 54.2 | 20.4 |
| 1 MiB download | 236 | 90 | 169 | 69 |
| 1 MiB upload | 825 | 131 | 178 | 92 |

TCP is loopback TCP on `127.0.0.1`. macOS is an Apple M2 on macOS 27.3; Linux is a 2-CPU arm64 Docker VM on the same machine. Except for downloads, the gap is much wider on macOS, where loopback TCP is slower.

The handlers do almost no work, so these numbers are mostly transport and `net/http` overhead. Tests that also query a database or do other real work spend most of their time there, so a whole test suite will not speed up by these ratios, and may not speed up at all.

To reproduce:

```sh
go test -run '^$' -bench . -benchtime 0.25s -count 6
```

## Notes

- zeroport is for tests and in-process communication. Connections are not encrypted or authenticated: any code that holds the `Network` or `Listener` can connect, so do not use it as a security boundary.
- As with TCP, dialing succeeds before the server calls `Accept`. If nothing is listening on the name, it fails at once with `ErrConnRefused`, so call `Listen` before you connect.
- In a `testing/synctest` bubble, shut everything down before the test function returns (for `net/http`, `Transport.CloseIdleConnections` and `Server.Close`). Otherwise synctest panics because goroutines are still blocked.
- Closing a listener does not close accepted connections, as with TCP. Connections that were not accepted yet are closed.
- A listener's address is its name. Clients get made-up addresses such as `192.0.2.1:10001` (a block reserved for documentation), so code that reads a client IP works.
- The buffer size is a limit, not an up-front allocation: a connection's buffers grow as data is written, do not shrink, and are released once both ends are closed.

## Development

```sh
go test -race ./...
(cd integration && go test -race ./...)
```

## License

MIT
