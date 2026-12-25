package integration

import (
	"io"
	"net"
	"net/url"
	"sync"
	"testing"
)

// BrokerProxy forwards one client to RabbitMQ and can stall what it sends.
type BrokerProxy struct {
	URL string
	mu  sync.Mutex // Held while stalled.

	connsMu sync.Mutex
	servers map[net.Conn]struct{}
}

func NewBrokerProxy(t *testing.T, s *Stack) *BrokerProxy {
	t.Helper()
	broker, err := url.Parse(s.RabbitMQURL)
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listener.Close() })
	upstream := broker.Host
	broker.Host = listener.Addr().String()
	p := &BrokerProxy{URL: broker.String(), servers: make(map[net.Conn]struct{})}
	t.Cleanup(p.Disconnect)
	go func() {
		for {
			client, err := listener.Accept()
			if err != nil {
				return
			}
			server, err := net.Dial("tcp", upstream)
			if err != nil {
				client.Close()
				continue
			}
			p.connsMu.Lock()
			p.servers[server] = struct{}{}
			p.connsMu.Unlock()
			go func() {
				defer client.Close()
				io.Copy(client, server)
			}()
			go func() {
				defer func() {
					p.connsMu.Lock()
					delete(p.servers, server)
					p.connsMu.Unlock()
					server.Close()
				}()
				buf := make([]byte, 32<<10)
				for {
					n, err := client.Read(buf)
					p.mu.Lock()
					_, writeErr := server.Write(buf[:n])
					p.mu.Unlock()
					if err != nil || writeErr != nil {
						return
					}
				}
			}()
		}
	}()
	return p
}

func (p *BrokerProxy) Stall()  { p.mu.Lock() }
func (p *BrokerProxy) Resume() { p.mu.Unlock() }

// Disconnect discards any traffic held by Stall before it can reach RabbitMQ.
func (p *BrokerProxy) Disconnect() {
	p.connsMu.Lock()
	defer p.connsMu.Unlock()
	for conn := range p.servers {
		conn.Close()
	}
}
