package integration

import (
	"bytes"
	"cmp"
	"encoding/json"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"
)

// loadRun is one `make load` against the local stack and what it must report.
type loadRun struct {
	scenario string
	reports  []string // One for each variant, by the suffix of its run ID.
	sellout  bool     // Customers end up holding every unit.
}

var loadRuns = []loadRun{
	{"smoke", []string{""}, true},
	{"hot-sku", []string{"-ordinary", "-flash"}, true},
	{"checkout", []string{""}, false},
	{"mixed", []string{""}, false},
	{"catalog", []string{""}, false},
	{"distributed", []string{""}, false},
	{"spike", []string{""}, false},
	{"soak", []string{""}, false},
}

type loadSummary struct {
	Label   string
	Verdict string
	Workers []struct{ Customers int }
	Sales   struct {
		OpeningUnits      int  `json:"opening_units"`
		AcknowledgedUnits int  `json:"acknowledged_units"`
		OversellUnits     *int `json:"oversell_units"`
	}
}

// TestLoadScenarios runs the load command against a system of its own, at the
// small profile. It proves the scripts, the audit and the gates, not capacity.
// Run it with `make load-local`. BLINKUT_LOAD_REPORTS names a directory in which
// to keep the reports, and BLINKUT_LOAD_PAYMENTS another payment profile than
// success, which smoke needs.
func TestLoadScenarios(t *testing.T) {
	if os.Getenv("BLINKUT_LOAD") == "" {
		t.Skip("set BLINKUT_LOAD=1, or run make load-local")
	}
	s := NewStack(t)
	profile := cmp.Or(os.Getenv("BLINKUT_LOAD_PAYMENTS"), "success")
	sys := StartSystem(t, s, map[string][]string{"checkout": {"MOCK_PAYMENT_PROFILE=" + profile}})
	// The flash variant needs a flash product that already exists.
	mustRunCommand(t, s, "seed", "-stores", "1", "-units", "20")

	facts := filepath.Join(t.TempDir(), "facts.json")
	if err := os.WriteFile(facts, []byte(`{"payment_profile":"`+profile+`"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, run := range loadRuns {
		t.Run(run.scenario, func(t *testing.T) {
			reports := reportsDir(t, run.scenario)
			out, code := makeLoad(t, s, "SCENARIO="+run.scenario, "HOST="+sys.Gateway.URL, "RUN_ID=t", "REPORTS="+reports, "AUDIT="+s.dir+"/audit", "FACTS="+facts)
			t.Logf("%s", out)
			if code != 0 {
				logGenerator(t, reports)
				t.Fatalf("exit code %d", code)
			}
			for _, suffix := range run.reports {
				got := readSummary(t, reports, "t"+suffix)
				if got.Verdict != "passed" || !strings.Contains(got.Label, "not M6 evidence") {
					t.Errorf("t%s: %+v", suffix, got)
				}
				oversell := got.Sales.OversellUnits
				if oversell == nil || *oversell != 0 || (run.sellout && got.Sales.AcknowledgedUnits != got.Sales.OpeningUnits) {
					t.Errorf("t%s sales: %+v", suffix, got.Sales)
				}
			}
			checkNoSecrets(t, sys, reports)
		})
	}
	// Each worker stages its own share of the customers. One report judges them all.
	for _, scenario := range []string{"checkout", "mixed", "distributed"} {
		t.Run(scenario+" with two workers", func(t *testing.T) {
			reports := reportsDir(t, scenario+"-workers")
			out, code := makeLoad(t, s, "SCENARIO="+scenario, "WORKERS=2", "DURATION_S=20", "HOST="+sys.Gateway.URL, "RUN_ID=w", "REPORTS="+reports, "AUDIT="+s.dir+"/audit", "FACTS="+facts)
			got := readSummary(t, reports, "w")
			if code != 0 || got.Verdict != "passed" || got.Sales.OversellUnits == nil || *got.Sales.OversellUnits != 0 || len(got.Workers) != 2 {
				logGenerator(t, reports)
				t.Errorf("exit code %d, %+v\n%s", code, got, out)
			}
			checkNoSecrets(t, sys, reports)
		})
	}
	t.Run("several workers", func(t *testing.T) {
		reports := reportsDir(t, "hot-sku-workers")
		out, code := makeLoad(t, s, "SCENARIO=hot-sku", "VARIANT=ordinary", "WORKERS=3", "HOST="+sys.Gateway.URL, "RUN_ID=w", "REPORTS="+reports, "AUDIT="+s.dir+"/audit")
		got := readSummary(t, reports, "w-ordinary")
		if code != 0 || got.Verdict != "passed" || got.Sales.OversellUnits == nil || *got.Sales.OversellUnits != 0 {
			logGenerator(t, reports)
			t.Errorf("exit code %d, %+v\n%s", code, got, out)
		}
		checkNoSecrets(t, sys, reports)
	})
	t.Run("a run without an audit does not pass", func(t *testing.T) {
		reports := t.TempDir()
		out, code := makeLoad(t, s, "SCENARIO=hot-sku", "VARIANT=ordinary", "USERS=20", "STOCK=5", "HOST="+sys.Gateway.URL, "RUN_ID=t", "REPORTS="+reports, "AUDIT=false")
		if got := readSummary(t, reports, "t-ordinary"); code == 0 || got.Verdict != "inconclusive" || got.Sales.OversellUnits != nil {
			t.Errorf("exit code %d, %+v\n%s", code, got, out)
		}
	})
}

func reportsDir(t *testing.T, scenario string) string {
	t.Helper()
	keep := os.Getenv("BLINKUT_LOAD_REPORTS")
	if keep == "" {
		return t.TempDir()
	}
	dir, err := filepath.Abs(filepath.Join(keep, time.Now().UTC().Format("20060102-150405-")+scenario))
	if err != nil {
		t.Fatal(err)
	}
	return dir
}

// makeLoad returns the output and exit code of make load with these variables.
func makeLoad(t *testing.T, s *Stack, variables ...string) (string, int) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), "make", append([]string{"--no-print-directory", "load"}, variables...)...)
	cmd.Dir = "../.."
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true, Pgid: s.group}
	cmd.Env = append(os.Environ(), "DATABASE_URL="+s.DatabaseURL)
	cmd.WaitDelay = 10 * time.Second
	out, err := cmd.CombinedOutput()
	if cmd.ProcessState == nil {
		t.Fatal(err)
	}
	return string(out), cmd.ProcessState.ExitCode()
}

func readSummary(t *testing.T, reports, runID string) (out loadSummary) {
	t.Helper()
	if err := json.Unmarshal([]byte(readFile(t, filepath.Join(reports, runID, "summary.json"))), &out); err != nil {
		t.Fatal(err)
	}
	return out
}

func logGenerator(t *testing.T, reports string) {
	logs, _ := filepath.Glob(filepath.Join(reports, "*", "locust*.log"))
	for _, name := range logs {
		t.Logf("%s:\n%s", name, readFile(t, name))
	}
}

// checkNoSecrets searches everything a run left behind.
func checkNoSecrets(t *testing.T, sys *System, reports string) {
	t.Helper()
	files := 0
	err := filepath.WalkDir(reports, func(name string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		files++
		content, err := os.ReadFile(name)
		if found := secretShapes.Find(content); found != nil {
			t.Errorf("%s contains %q", name, found)
		}
		if slices.ContainsFunc(append(sys.Secrets, sys.DatabaseURL), func(secret string) bool { return bytes.Contains(content, []byte(secret)) }) {
			t.Errorf("%s contains a secret", name)
		}
		return err
	})
	if err != nil || files < 8 {
		t.Errorf("searched %d files: %v", files, err)
	}
}
