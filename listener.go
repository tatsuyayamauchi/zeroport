// Package zeroport provides in-memory implementations of [net.Listener] and
// [net.Conn], so that clients and servers can talk to each other inside one
// process without opening a port.
//
// Any server that accepts a net.Listener (net/http, Echo, Gin, gRPC, ...) and
// any client with a pluggable dialer can use it unchanged. It also works inside
// a [testing/synctest] bubble.
package zeroport

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
)

// DefaultBufferSize is the per-direction buffer limit used when 0 is given.
const DefaultBufferSize = 64 << 10

// minBufferSize is the size a buffer starts at when it is first written to.
const minBufferSize = 512

const networkName = "zeroport"

var (
	// ErrAddrInUse is returned by [Network.Listen] when the name is taken.
	ErrAddrInUse = errors.New("address already in use")
	// ErrConnRefused is returned when nothing is listening on the address.
	ErrConnRefused = errors.New("connection refused")
)

// Addr is the address of a [Listener]: the name it was given.
type Addr struct{ name string }

func (Addr) Network() string  { return networkName }
func (a Addr) String() string { return a.name }

// clientAddrs hands out client addresses. They are *net.TCPAddr values from
// 192.0.2.0/24, a block reserved for documentation, so that code expecting an
// IP address and port, such as HTTP middleware, works unchanged.
type clientAddrs struct{ n atomic.Uint64 }

func (a *clientAddrs) next() net.Addr {
	const firstPort, ports, hosts = 10001, 65535 - 10001 + 1, 254
	i := a.n.Add(1) - 1
	return &net.TCPAddr{
		IP:   net.IPv4(192, 0, 2, byte(1+i/ports%hosts)),
		Port: int(firstPort + i%ports),
	}
}

// Listener is an in-memory [net.Listener]. Create one with [Listen] or
// [Network.Listen].
type Listener struct {
	addr    Addr
	size    int
	clients *clientAddrs // shared by the listeners of a Network
	onClose func()
	once    sync.Once

	mu      sync.Mutex
	arrived sync.Cond // signaled when pending or closed changes
	pending []*Conn   // server ends that were dialed but not accepted yet
	closed  bool
}

var _ net.Listener = (*Listener)(nil)

// Listen returns an unnamed Listener, reachable only through its own Dial and
// DialContext methods. bufferSize is the most bytes buffered in each
// direction of a connection; 0 means [DefaultBufferSize]. Buffers are allocated
// as data is written, so a large limit costs nothing until it is used. It panics
// if bufferSize is negative.
func Listen(bufferSize int) *Listener { return newListener(networkName, bufferSize, new(clientAddrs)) }

func newListener(name string, size int, clients *clientAddrs) *Listener {
	l := &Listener{addr: Addr{name}, size: bufferSize(size), clients: clients}
	l.arrived.L = &l.mu
	return l
}

// Addr returns the listener's address.
func (l *Listener) Addr() net.Addr { return l.addr }

// Close stops accepting connections and unblocks pending Accept calls. As with
// any net.Listener, connections already accepted stay open. Those still waiting
// to be accepted are closed, so their clients read io.EOF.
func (l *Listener) Close() error {
	l.once.Do(func() {
		// Release the name first: once Accept fails, it must be free to reuse.
		if l.onClose != nil {
			l.onClose()
		}
		l.mu.Lock()
		pending := l.pending
		l.pending, l.closed = nil, true
		l.arrived.Broadcast()
		l.mu.Unlock()
		for _, c := range pending {
			c.Close()
		}
	})
	return nil
}

// Accept waits for the next connection. After Close it returns an error
// matching [net.ErrClosed].
func (l *Listener) Accept() (net.Conn, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for len(l.pending) == 0 && !l.closed {
		l.arrived.Wait()
	}
	if l.closed {
		return nil, opError("accept", l.addr, net.ErrClosed)
	}
	c := l.pending[0]
	l.pending[0] = nil
	l.pending = l.pending[1:]
	return c, nil
}

// Dial is DialContext with [context.Background].
func (l *Listener) Dial() (net.Conn, error) { return l.DialContext(context.Background(), "", "") }

// DialContext connects to the listener. As with TCP, it does not wait for
// Accept: the connection is queued and can be written to right away. The queue
// has no limit. DialContext never blocks, and fails only if the listener is
// closed ([ErrConnRefused]) or ctx is already done.
//
// The network and address arguments are ignored; they exist so the method fits
// [net/http.Transport.DialContext].
func (l *Listener) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	if err := ctx.Err(); err != nil {
		return nil, opError("dial", l.addr, err)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return nil, opError("dial", l.addr, ErrConnRefused)
	}
	c, s := newPipe(l.size, l.clients.next(), l.addr)
	l.pending = append(l.pending, s)
	l.arrived.Signal()
	return c, nil
}

func bufferSize(n int) int {
	if n < 0 {
		panic("zeroport: negative buffer size")
	}
	if n == 0 {
		return DefaultBufferSize
	}
	return n
}

func opError(op string, a net.Addr, err error) error {
	return &net.OpError{Op: op, Net: networkName, Addr: a, Err: err}
}
