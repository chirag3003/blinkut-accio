package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
)

// Collector is the real Collector Contrib, at the version compose.yaml pins,
// running deploy/observability/collector.yaml against a stub destination. It
// reads the Docker log files written to LogDir and keeps its offsets across
// Stop and Start.
type Collector struct {
	URL    string // Its OTLP/HTTP receiver.
	LogDir string
	image  string
	name   string
	health string
	args   []string
	output *os.File
	stdin  io.WriteCloser
	run    *exec.Cmd
}

// NewCollector starts a Collector that exports to destination, with env added
// to the settings the tests share.
func NewCollector(t *testing.T, destination *Receiver, env ...string) *Collector {
	t.Helper()
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	c := &Collector{LogDir: t.TempDir(), image: collectorImage(t, root), name: fmt.Sprintf("blinkut-test-collector-%d-%d", os.Getpid(), freePort(t))}
	offsets := t.TempDir()
	key := filepath.Join(t.TempDir(), "key")
	// Secret files commonly end in a newline.
	if err := os.WriteFile(key, []byte("test-ingestion-key\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	// Monitoring receivers validate that a password file exists and is non-empty.
	monitorPass := filepath.Join(t.TempDir(), "monitor-pass")
	if err := os.WriteFile(monitorPass, []byte("unused-monitor-pass"), 0o600); err != nil {
		t.Fatal(err)
	}
	if c.output, err = os.Create(filepath.Join(t.TempDir(), "collector.log")); err != nil {
		t.Fatal(err)
	}
	otlp, health := freePort(t), freePort(t)
	c.URL = fmt.Sprintf("http://127.0.0.1:%d", otlp)
	c.health = fmt.Sprintf("http://127.0.0.1:%d", health)
	// The host network reaches the stub on loopback. Ports are random.
	c.args = []string{"--network", "host", "--user", fmt.Sprintf("%d:%d", os.Getuid(), os.Getgid()),
		"-v", root + "/deploy/observability/collector.yaml:/etc/otelcol/collector.yaml:ro",
		"-v", c.LogDir + ":/var/lib/docker/containers:ro",
		"-v", "/:/hostfs:ro",
		"-v", offsets + ":/var/lib/otelcol/offsets",
		"-v", key + ":/run/secrets/signoz_ingestion_key:ro",
		"-v", monitorPass + ":/run/secrets/postgres_monitor_password:ro",
		"-v", monitorPass + ":/run/secrets/rabbitmq_monitor_password:ro"}
	for _, setting := range append([]string{
		"SIGNOZ_ENDPOINT=" + destination.server.URL,
		"SIGNOZ_INGESTION_KEY_FILE=/run/secrets/signoz_ingestion_key",
		"ENVIRONMENT=rehearsal",
		"COLLECTION_INTERVAL=1s",
		"COLLECTOR_DECISION_WAIT=1s",
		"COLLECTOR_HOST_ROOT=/hostfs",
		"POSTGRES_ENDPOINT=127.0.0.1:1",
		"REDIS_ENDPOINT=127.0.0.1:1",
		"RABBITMQ_ENDPOINT=http://127.0.0.1:1",
		fmt.Sprintf("COLLECTOR_OTLP_ADDR=127.0.0.1:%d", otlp),
		fmt.Sprintf("COLLECTOR_HEALTH_ADDR=127.0.0.1:%d", health),
		fmt.Sprintf("COLLECTOR_METRICS_PORT=%d", freePort(t)),
	}, env...) {
		c.args = append(c.args, "-e", setting)
	}
	t.Cleanup(func() {
		c.Stop(t)
		if t.Failed() {
			log, _ := os.ReadFile(c.output.Name())
			t.Logf("collector output:\n%s", log[max(0, len(log)-8000):])
		}
	})
	c.Start(t)
	return c
}

func (c *Collector) Start(t *testing.T) {
	t.Helper()
	args := append([]string{"-c", `docker run --rm --name "$0" "$@" & read -r _; docker rm -f "$0" >/dev/null 2>&1; wait`, c.name}, c.args...)
	c.run = exec.Command("bash", append(args, c.image, "--config=/etc/otelcol/collector.yaml")...)
	c.run.Stdout, c.run.Stderr = c.output, c.output
	var err error
	// The container goes when this pipe closes, even if the test runner dies.
	if c.stdin, err = c.run.StdinPipe(); err != nil {
		t.Fatal(err)
	}
	if err := c.run.Start(); err != nil {
		t.Fatal(err)
	}
	Eventually(t, 30*time.Second, func() bool {
		client := http.Client{Timeout: time.Second}
		resp, err := client.Get(c.health)
		if err != nil {
			return false
		}
		resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	})
}

// Stop ends the Collector as Swarm does, with SIGTERM, letting it flush.
func (c *Collector) Stop(t *testing.T) {
	t.Helper()
	if c.run == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	exec.CommandContext(ctx, "docker", "stop", "-t", "30", c.name).Run()
	c.stdin.Close()
	c.run.Wait()
	c.run = nil
}

// Send posts one OTLP request to the Collector.
func (c *Collector) Send(t *testing.T, path string, message proto.Message) {
	t.Helper()
	body, err := proto.Marshal(message)
	if err != nil {
		t.Fatal(err)
	}
	client := http.Client{Timeout: 10 * time.Second}
	resp, err := client.Post(c.URL+path, "application/x-protobuf", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("%s: %s", path, resp.Status)
	}
}

// Write appends records to a container's log as Docker's json-file driver
// does. A record that is not a string is written as the JSON a service prints.
// labels become the attrs that the driver's labels option adds.
func (c *Collector) Write(t *testing.T, container string, labels map[string]string, records ...any) {
	t.Helper()
	dir := filepath.Join(c.LogDir, container)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	var lines bytes.Buffer
	for _, record := range records {
		text, ok := record.(string)
		if !ok {
			data, err := json.Marshal(record)
			if err != nil {
				t.Fatal(err)
			}
			text = string(data)
		}
		// The fields in the order Docker writes them.
		envelope := struct {
			Log    string            `json:"log"`
			Stream string            `json:"stream"`
			Attrs  map[string]string `json:"attrs,omitempty"`
			Time   string            `json:"time"`
		}{text + "\n", "stdout", labels, time.Now().UTC().Format(time.RFC3339Nano)}
		data, err := json.Marshal(envelope)
		if err != nil {
			t.Fatal(err)
		}
		lines.Write(append(data, '\n'))
	}
	file, err := os.OpenFile(filepath.Join(dir, container+"-json.log"), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	if _, err := file.Write(lines.Bytes()); err != nil {
		t.Fatal(err)
	}
}

func collectorImage(t *testing.T, root string) string {
	t.Helper()
	compose, err := os.ReadFile(filepath.Join(root, "compose.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	image := regexp.MustCompile(`otel/opentelemetry-collector-contrib:\S+`).FindString(string(compose))
	if image == "" {
		t.Fatal("compose.yaml pins no Collector image")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	if exec.CommandContext(ctx, "docker", "image", "inspect", image).Run() != nil {
		if out, err := exec.CommandContext(ctx, "docker", "pull", "-q", image).CombinedOutput(); err != nil {
			t.Fatalf("pull %s: %v: %s", image, err, strings.TrimSpace(string(out)))
		}
	}
	return image
}

func freePort(t *testing.T) int {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	return listener.Addr().(*net.TCPAddr).Port
}
