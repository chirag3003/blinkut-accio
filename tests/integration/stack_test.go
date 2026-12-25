package integration

import (
	"bufio"
	"context"
	"crypto/rand"
	"fmt"
	"os"
	"os/exec"
	"syscall"
	"testing"
	"time"

	"blinkut/internal/postgres"
	"blinkut/internal/rabbitmq"
	"blinkut/internal/redis"
)

type Stack struct {
	DatabaseURL, RedisURL, RabbitMQURL string
	prefix, dir                        string
	group                              int
	// gatewayDefaults come before explicit variables, which override them.
	gatewayDefaults []string
}

func NewStack(t *testing.T) *Stack {
	t.Helper()
	s := &Stack{prefix: "blinkut-" + rand.Text()}
	cmd := exec.Command("bash", "dependencies.sh", s.prefix)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Stderr = os.Stderr
	in, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	s.group = cmd.Process.Pid
	t.Cleanup(func() {
		fmt.Fprintln(in, "done")
		in.Close()
		if err := cmd.Wait(); err != nil {
			t.Errorf("dependency supervisor: %v", err)
		}
	})
	scanner := bufio.NewScanner(out)
	line := func() string {
		if !scanner.Scan() {
			t.Fatalf("failed to start dependencies: %v", scanner.Err())
		}
		return scanner.Text()
	}
	s.dir = line()
	s.DatabaseURL = "postgres://postgres:test@" + line() + "/postgres?sslmode=disable"
	s.RedisURL = "redis://" + line()
	s.RabbitMQURL = "amqp://test:test@" + line() + "/"
	keyPath, _, _ := WriteTestKeyPEM(t, s.dir, "default-signing-key")
	s.gatewayDefaults = []string{
		"JWT_SIGNING_KEY_FILE=" + keyPath,
		"OTP_HMAC_SECRET=" + rand.Text() + rand.Text(),
	}
	build := exec.CommandContext(t.Context(), "go", "build", "-p", "2", "-o", s.dir+"/", "./services/...", "./cmd/migrate")
	build.SysProcAttr = &syscall.SysProcAttr{Setpgid: true, Pgid: s.group}
	build.Env = append(os.Environ(), "GOMAXPROCS=2")
	build.Dir = "../.."
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	for _, dep := range []string{"postgres", "redis", "rabbitmq"} {
		s.wait(t, dep)
	}
	s.Migrate(t)
	return s
}

func (s *Stack) wait(t *testing.T, dep string) {
	t.Helper()
	Eventually(t, time.Minute, func() bool {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		switch dep {
		case "postgres":
			pool, err := postgres.Open(ctx, s.DatabaseURL, 1)
			if err != nil {
				return false
			}
			pool.Close()
		case "redis":
			client, err := redis.Open(ctx, s.RedisURL, 1)
			if err != nil {
				return false
			}
			client.Close()
		case "rabbitmq":
			conn, err := rabbitmq.Open(s.RabbitMQURL, time.Second)
			if err != nil {
				return false
			}
			conn.CloseDeadline(time.Now().Add(time.Second))
		default:
			t.Fatalf("unknown dependency: %s", dep)
		}
		return true
	})
}

func (s *Stack) Migrate(t *testing.T) string {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), s.dir+"/migrate")
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true, Pgid: s.group}
	cmd.Dir = "../.."
	cmd.Env = []string{"DATABASE_URL=" + s.DatabaseURL}
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("migrate: %v\n%s", err, out)
	}
	return string(out)
}

func (s *Stack) KillDependency(t *testing.T, dep string) {
	t.Helper()
	s.docker(t, "kill", dep)
}

func (s *Stack) RestartDependency(t *testing.T, dep string) {
	t.Helper()
	s.docker(t, "restart", dep)
	s.wait(t, dep)
}

func (s *Stack) docker(t *testing.T, op, dep string) {
	t.Helper()
	if dep != "postgres" && dep != "redis" && dep != "rabbitmq" {
		t.Fatalf("unknown dependency: %s", dep)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "docker", op, s.prefix+"-"+dep)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("%s %s: %v\n%s", op, dep, err, out)
	}
}

func Eventually(t *testing.T, within time.Duration, ready func() bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), within)
	defer cancel()
	tick := time.NewTicker(50 * time.Millisecond)
	defer tick.Stop()
	for !ready() {
		select {
		case <-ctx.Done():
			t.Fatalf("condition not met within %s", within)
		case <-tick.C:
		}
	}
}
