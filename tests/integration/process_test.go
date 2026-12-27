package integration

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"net"
	"os"
	"os/exec"
	"syscall"
	"testing"
	"time"
)

type Process struct {
	URL       string
	stack     *Stack
	name, log string
	env       []string
	cmd       *exec.Cmd
	done      chan struct{}
}

func (s *Stack) Start(t *testing.T, name string, env ...string) *Process {
	t.Helper()
	p := &Process{stack: s, name: name, env: append([]string(nil), env...)}
	t.Cleanup(func() {
		if p.cmd != nil {
			p.Stop(t)
		}
		if p.log != "" {
			p.LogLines(t) // Every test checks that the logs are structured.
		}
		if t.Failed() && p.log != "" {
			t.Logf("%s: %s", name, p.Logs(t))
		}
	})
	p.start(t)
	return p
}

// freeAddr returns a free address below the ports Linux gives to outgoing
// connections (32768 and up), so nothing takes it while a service restarts.
func freeAddr(t *testing.T) string {
	t.Helper()
	for range 100 {
		ln, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", 12000+rand.IntN(20000)))
		if err == nil {
			defer ln.Close()
			return ln.Addr().String()
		}
	}
	t.Fatal("no free port")
	return ""
}

func (p *Process) start(t *testing.T) {
	t.Helper()
	s := p.stack
	log, err := os.CreateTemp(s.dir, p.name+"-*.log")
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	p.log = log.Name()
	addr := freeAddr(t)
	if p.URL != "" {
		addr = p.URL[len("http://"):]
	}
	cmd := exec.Command(s.binDir + "/" + p.name)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true, Pgid: s.group}
	cmd.Stdout, cmd.Stderr = log, log
	cmd.Env = []string{
		"HTTP_ADDR=" + addr, "GOMAXPROCS=2",
		"DATABASE_URL=" + s.DatabaseURL, "REDIS_URL=" + s.RedisURL, "RABBITMQ_URL=" + s.RabbitMQURL,
	}
	cmd.Env = append(cmd.Env, InternalAuthEnv()...)
	if p.name == "gateway" {
		cmd.Env = append(cmd.Env, s.gatewayDefaults...)
	}
	if p.name == "checkout" {
		cmd.Env = append(cmd.Env, "PAYMENT_WEBHOOK_SECRET="+webhookSecret)
	}
	// For duplicate keys the last value wins, so explicit variables override.
	cmd.Env = append(cmd.Env, p.env...)
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	p.cmd, p.done = cmd, make(chan struct{})
	go func() {
		cmd.Wait()
		close(p.done)
	}()
	Eventually(t, 15*time.Second, func() bool {
		select {
		case <-p.done:
			t.Fatalf("%s exited before ready: %s", p.name, p.Logs(t))
		default:
		}
		for _, line := range bytes.Split(p.Logs(t), []byte("\n")) {
			var event struct{ Message, Addr string }
			if json.Unmarshal(line, &event) == nil && event.Message == "ready" {
				if event.Addr != "" {
					p.URL = "http://" + event.Addr
				}
				return true
			}
		}
		return false
	})
}

func (p *Process) Logs(t *testing.T) []byte {
	t.Helper()
	b, err := os.ReadFile(p.log)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func (p *Process) Stop(t *testing.T) {
	t.Helper()
	p.cmd.Process.Signal(syscall.SIGTERM)
	select {
	case <-p.done:
	case <-time.After(15 * time.Second):
		p.cmd.Process.Kill()
		<-p.done
	}
	if !p.cmd.ProcessState.Success() {
		t.Errorf("%s: %v", p.name, p.cmd.ProcessState)
	}
	p.cmd = nil
}

func (p *Process) Kill(t *testing.T) {
	t.Helper()
	if err := p.cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	<-p.done
	p.cmd = nil
}

// Restart keeps the same address so peers don't need to be reconfigured.
func (p *Process) Restart(t *testing.T, env ...string) {
	t.Helper()
	if p.cmd != nil {
		p.Stop(t)
	}
	p.env = append(p.env, env...)
	p.start(t)
}
