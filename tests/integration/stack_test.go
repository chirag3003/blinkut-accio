package integration

import (
	"bufio"
	"context"
	"crypto/rand"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"sync"
	"syscall"
	"testing"
	"time"

	"blinkut/internal/postgres"
	"blinkut/internal/rabbitmq"
	"blinkut/internal/redis"

	"github.com/jackc/pgx/v5/pgxpool"
	goredis "github.com/redis/go-redis/v9"
)

const defaultParallelStacks = 3

var (
	binOnce     sync.Once
	binDir      string
	binBuildErr error

	stackSemOnce sync.Once
	stackSem     chan struct{}
)

func TestMain(m *testing.M) {
	code := m.Run()
	if binDir != "" {
		_ = os.RemoveAll(binDir)
	}
	os.Exit(code)
}

func ensureBinaries(t *testing.T) string {
	t.Helper()
	binOnce.Do(func() {
		dir, err := os.MkdirTemp("", "blinkut-bins-*")
		if err != nil {
			binBuildErr = fmt.Errorf("create binary dir: %w", err)
			return
		}
		build := exec.Command("go", "build", "-p", "2", "-o", dir+"/", "./services/...", "./cmd/...")
		build.Env = append(os.Environ(), "GOMAXPROCS=2")
		build.Dir = "../.."
		if out, err := build.CombinedOutput(); err != nil {
			_ = os.RemoveAll(dir)
			binBuildErr = fmt.Errorf("build: %w\n%s", err, out)
			return
		}
		binDir = dir
	})
	if binBuildErr != nil {
		t.Fatal(binBuildErr)
	}
	return binDir
}

func parallelStackCap() int {
	if raw := os.Getenv("BLINKUT_TEST_PARALLEL"); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			return n
		}
	}
	return defaultParallelStacks
}

func acquireStackSlot(t *testing.T) {
	t.Helper()
	stackSemOnce.Do(func() {
		stackSem = make(chan struct{}, parallelStackCap())
	})
	select {
	case stackSem <- struct{}{}:
		t.Cleanup(func() { <-stackSem })
	case <-t.Context().Done():
		t.Fatalf("waiting for stack slot: %v", t.Context().Err())
	}
}

type Stack struct {
	DatabaseURL, RedisURL, RabbitMQURL string
	prefix, dir, binDir                string
	group                              int
	withBroker                         bool
	// gatewayDefaults come before explicit variables, which override them.
	gatewayDefaults []string
}

func NewStack(t *testing.T) *Stack {
	t.Helper()
	return newStack(t, true)
}

// NewStackWithoutBroker starts PostgreSQL and Redis without RabbitMQ for tests
// that do not interact with the broker.
func NewStackWithoutBroker(t *testing.T) *Stack {
	t.Helper()
	return newStack(t, false)
}

func newStack(t *testing.T, withBroker bool) *Stack {
	t.Helper()
	bins := ensureBinaries(t)
	acquireStackSlot(t)
	s := &Stack{prefix: "blinkut-" + rand.Text(), binDir: bins, withBroker: withBroker}
	brokerArg := "with-broker"
	if !withBroker {
		brokerArg = "no-broker"
	}
	cmd := exec.Command("bash", "dependencies.sh", s.prefix, brokerArg)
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
	entries, err := os.ReadDir(s.binDir)
	if err != nil {
		t.Fatalf("read binary dir: %v", err)
	}
	for _, e := range entries {
		if err := os.Symlink(filepath.Join(s.binDir, e.Name()), filepath.Join(s.dir, e.Name())); err != nil {
			t.Fatalf("link %s: %v", e.Name(), err)
		}
	}
	s.DatabaseURL = "postgres://postgres:test@" + line() + "/postgres?sslmode=disable"
	s.RedisURL = "redis://" + line()
	s.RabbitMQURL = "amqp://test:test@" + line() + "/"
	keyPath, _, _ := WriteTestKeyPEM(t, s.dir, "default-signing-key")
	s.gatewayDefaults = []string{
		"JWT_SIGNING_KEY_FILE=" + keyPath,
		"OTP_HMAC_SECRET=" + rand.Text() + rand.Text(),
	}
	deps := []string{"postgres", "redis"}
	if withBroker {
		deps = append(deps, "rabbitmq")
	}
	errs := make([]error, len(deps))
	var wg sync.WaitGroup
	for i, dep := range deps {
		wg.Add(1)
		go func(i int, dep string) {
			defer wg.Done()
			errs[i] = s.waitDep(t.Context(), dep)
		}(i, dep)
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("waiting for %s: %v", deps[i], err)
		}
	}
	s.Migrate(t)
	return s
}

func (s *Stack) waitDep(parent context.Context, dep string) error {
	ctx, cancel := context.WithTimeout(parent, time.Minute)
	defer cancel()
	tick := time.NewTicker(50 * time.Millisecond)
	defer tick.Stop()
	for {
		if s.depReady(ctx, dep) {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("not ready within 1m")
		case <-tick.C:
		}
	}
}

func (s *Stack) depReady(parent context.Context, dep string) bool {
	ctx, cancel := context.WithTimeout(parent, time.Second)
	defer cancel()
	switch dep {
	case "postgres":
		pool, err := postgres.Open(ctx, s.DatabaseURL, 1)
		if err != nil {
			return false
		}
		pool.Close()
		return true
	case "redis":
		client, err := redis.Open(ctx, s.RedisURL, 1)
		if err != nil {
			return false
		}
		client.Close()
		return true
	case "rabbitmq":
		conn, err := rabbitmq.Open(s.RabbitMQURL, time.Second)
		if err != nil {
			return false
		}
		conn.CloseDeadline(time.Now().Add(time.Second))
		return true
	default:
		return false
	}
}

func (s *Stack) wait(t *testing.T, dep string) {
	t.Helper()
	if dep != "postgres" && dep != "redis" && dep != "rabbitmq" {
		t.Fatalf("unknown dependency: %s", dep)
	}
	if err := s.waitDep(t.Context(), dep); err != nil {
		t.Fatalf("waiting for %s: %v", dep, err)
	}
}

func (s *Stack) Migrate(t *testing.T) string {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), s.binDir+"/migrate")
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
	if dep == "rabbitmq" && !s.withBroker {
		t.Fatalf("%s rabbitmq: stack was created without broker", op)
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

func testRedis(t *testing.T, s *Stack) *goredis.Client {
	t.Helper()
	rdb, err := redis.Open(t.Context(), s.RedisURL, 2)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { rdb.Close() })
	return rdb
}

func testPool(t *testing.T, s *Stack) *pgxpool.Pool {
	t.Helper()
	pool, err := postgres.Open(t.Context(), s.DatabaseURL, 4)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}
