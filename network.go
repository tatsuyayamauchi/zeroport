package zeroport

import (
	"context"
	"net"
	"sync"
)

// Network is a set of listeners addressed by name. There is no global registry:
// create one Network per test and parallel tests cannot see each other.
type Network struct {
	size      int
	clients   clientAddrs
	mu        sync.Mutex
	listeners map[string]*Listener
}

// NewNetwork returns an empty Network. See [Listen] for bufSize.
func NewNetwork(bufSize int) *Network {
	return &Network{size: bufferSize(bufSize), listeners: map[string]*Listener{}}
}

// Listen announces name on the network. It returns an error matching
// [ErrAddrInUse] while another open listener holds the name. Names are compared
// exactly: they are case-sensitive, and a name like ":80" is not a wildcard.
func (n *Network) Listen(name string) (*Listener, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if _, ok := n.listeners[name]; ok {
		return nil, opError("listen", Addr{name}, ErrAddrInUse)
	}
	l := newListener(name, n.size, &n.clients)
	l.onClose = func() {
		n.mu.Lock()
		defer n.mu.Unlock()
		delete(n.listeners, name)
	}
	n.listeners[name] = l
	return l, nil
}

// DialContext connects to the listener named address. If there is none and
// address has the form "host:port", it tries "host". The network argument is
// ignored; it exists so the method fits [net/http.Transport.DialContext].
//
// It fails at once with an error matching [ErrConnRefused] if there is no such
// listener, and otherwise behaves like [Listener.DialContext].
func (n *Network) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	l := n.lookup(address)
	if l == nil {
		return nil, opError("dial", Addr{address}, ErrConnRefused)
	}
	return l.DialContext(ctx, network, address)
}

func (n *Network) lookup(address string) *Listener {
	n.mu.Lock()
	defer n.mu.Unlock()
	if l := n.listeners[address]; l != nil {
		return l
	}
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return nil
	}
	return n.listeners[host]
}
