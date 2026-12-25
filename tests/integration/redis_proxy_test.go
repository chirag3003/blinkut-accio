package integration

import (
	"bytes"
	"net"
	"net/url"
	"sync"
	"testing"
)

// RedisProxy forwards clients to the stack's Redis. It can hold one of their
// script calls back while everything else passes, or drop them all.
type RedisProxy struct {
	URL string

	mu            sync.Mutex
	cut           bool
	held, release chan struct{}
}

func NewRedisProxy(t *testing.T, s *Stack) *RedisProxy {
	t.Helper()
	target, err := url.Parse(s.RedisURL)
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listener.Close() })
	p := &RedisProxy{URL: "redis://" + listener.Addr().String()}
	go func() {
		for {
			client, err := listener.Accept()
			if err != nil {
				return
			}
			server, err := net.Dial("tcp", target.Host)
			if err != nil || p.isCut() {
				if err == nil {
					server.Close()
				}
				client.Close()
				continue
			}
			go p.copy(client, server, false)
			go p.copy(server, client, true)
		}
	}()
	return p
}

func (p *RedisProxy) copy(dst, src net.Conn, fromClient bool) {
	defer dst.Close()
	buf := make([]byte, 64<<10)
	for {
		n, err := src.Read(buf)
		if p.isCut() {
			return
		}
		if fromClient && bytes.Contains(buf[:n], []byte("evalsha")) {
			p.mu.Lock()
			held, release := p.held, p.release
			p.held = nil
			p.mu.Unlock()
			if held != nil {
				close(held)
				<-release
			}
		}
		if _, writeErr := dst.Write(buf[:n]); err != nil || writeErr != nil {
			return
		}
	}
}

// Cut drops every request and connection until Restore.
func (p *RedisProxy) Cut()     { p.setCut(true) }
func (p *RedisProxy) Restore() { p.setCut(false) }

func (p *RedisProxy) setCut(cut bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.cut = cut
}

func (p *RedisProxy) isCut() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.cut
}

// HoldNextScript holds the next script call. held closes when it arrives;
// release lets it through.
func (p *RedisProxy) HoldNextScript(t *testing.T) (held <-chan struct{}, release func()) {
	t.Helper()
	p.mu.Lock()
	defer p.mu.Unlock()
	arrived, gate := make(chan struct{}), make(chan struct{})
	p.held, p.release = arrived, gate
	release = sync.OnceFunc(func() { close(gate) })
	t.Cleanup(release)
	return arrived, release
}
