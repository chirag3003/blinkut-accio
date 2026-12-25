package integration

import (
	"bytes"
	"io"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sync"
	"testing"
)

// Balancer is the one address of a service with several replicas. It gives each
// connection to the next replica that accepts it.
type Balancer struct {
	URL string

	mu       sync.Mutex
	next     int
	replicas []string
}

func NewBalancer(t *testing.T) *Balancer {
	t.Helper()
	listener, err := net.Listen("tcp", freeAddr(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listener.Close() })
	b := &Balancer{URL: "http://" + listener.Addr().String()}
	go func() {
		for {
			client, err := listener.Accept()
			if err != nil {
				return
			}
			go b.serve(client)
		}
	}()
	return b
}

func (b *Balancer) Add(p *Process) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.replicas = append(b.replicas, p.URL[len("http://"):])
}

func (b *Balancer) serve(client net.Conn) {
	defer client.Close()
	b.mu.Lock()
	b.next++
	replicas, first := b.replicas, b.next
	b.mu.Unlock()
	for i := range replicas {
		server, err := net.Dial("tcp", replicas[(first+i)%len(replicas)])
		if err != nil {
			continue
		}
		go func() {
			defer client.Close()
			io.Copy(client, server)
		}()
		io.Copy(server, client)
		server.Close()
		return
	}
}

// System is all five services with two replicas each. Every service, client and
// payment callback reaches another service through its balancer.
type System struct {
	*Stack
	Gateway                                             *Balancer
	Gateways, Catalogs, Inventories, Checkouts, Workers []*Process
	Secrets                                             []string // Values that no log may contain.
}

const systemOTP = "480275"

// StartSystem gives each service the variables of env[name] besides the shared ones.
func StartSystem(t *testing.T, s *Stack, env map[string][]string) *System {
	t.Helper()
	sys := &System{Stack: s, Gateway: NewBalancer(t)}
	catalog, inventory, checkout := NewBalancer(t), NewBalancer(t), NewBalancer(t)
	key, _, _ := WriteTestKeyPEM(t, s.dir, "system-key")
	shared := []string{
		"CATALOG_URL=" + catalog.URL, "INVENTORY_URL=" + inventory.URL, "CHECKOUT_URL=" + checkout.URL,
		"GATEWAY_URL=" + sys.Gateway.URL, "JWKS_URL=" + sys.Gateway.URL + "/.well-known/jwks.json",
		"JWT_SIGNING_KEY_ID=system-key", "JWT_SIGNING_KEY_FILE=" + key,
		"MOCK_OTP_ENABLED=true", "MOCK_OTP_CODE=" + systemOTP, "EVAL_ENABLED=true",
		// The balancer hides the clients' addresses, so they send their own.
		"TRUSTED_PROXIES=127.0.0.1",
	}
	for range 2 {
		for _, service := range []struct {
			name     string
			replicas *[]*Process
			balancer *Balancer
		}{
			{"gateway", &sys.Gateways, sys.Gateway}, {"catalog", &sys.Catalogs, catalog},
			{"inventory", &sys.Inventories, inventory}, {"checkout", &sys.Checkouts, checkout},
			{"notification", &sys.Workers, nil},
		} {
			p := s.Start(t, service.name, slices.Concat(shared, env[service.name])...)
			*service.replicas = append(*service.replicas, p)
			if service.balancer != nil {
				service.balancer.Add(p)
			}
		}
	}
	sys.Secrets = []string{webhookSecret, DefaultGatewaySecret, DefaultCheckoutSecret, DefaultCatalogSecret, DefaultInventorySecret,
		s.gatewayDefaults[1][len("OTP_HMAC_SECRET="):]}
	return sys
}

// Shapes that a log must never show, whoever they belong to.
var secretShapes = regexp.MustCompile(`eyJ[A-Za-z0-9_-]{8,}|refresh_token=|(?i:bearer )|v1=[0-9a-f]{16}|PRIVATE KEY|` +
	`\+91\d{10}|(?:^|[^0-9A-Za-z.])` + systemOTP + `(?:[^0-9A-Za-z]|$)`)

// CheckLogs searches every log of the stack, those of earlier runs of a
// restarted process included, for codes, tokens, cookies, secrets and phones.
func (sys *System) CheckLogs(t *testing.T) {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(sys.dir, "*.log"))
	if err != nil {
		t.Fatal(err)
	}
	total := 0
	for _, file := range files {
		log, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		total += len(log)
		if found := secretShapes.Find(log); found != nil {
			t.Errorf("%s contains %q", filepath.Base(file), found)
		}
		for i, secret := range sys.Secrets {
			if bytes.Contains(log, []byte(secret)) {
				t.Errorf("%s contains secret number %d", filepath.Base(file), i)
			}
		}
	}
	if len(files) < 10 || total == 0 {
		t.Fatalf("searched only %d logs with %d bytes", len(files), total)
	}
	t.Logf("searched %d logs, %d KB, for %d secrets", len(files), total>>10, len(sys.Secrets))
}
