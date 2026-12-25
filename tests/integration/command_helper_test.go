package integration

import (
	"fmt"
	"os"
	"os/exec"
	"syscall"
	"testing"
)

// runCommand runs one operator command against the stack's database and
// returns its combined output. The command fails the test only when the
// caller wants it to.
func runCommand(t *testing.T, s *Stack, name string, args ...string) (string, error) {
	t.Helper()
	out, err := operatorCommand(t, s, name, args...).CombinedOutput()
	return string(out), err
}

func operatorCommand(t *testing.T, s *Stack, name string, args ...string) *exec.Cmd {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), s.dir+"/"+name, args...)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true, Pgid: s.group}
	cmd.Dir = "../.."
	cmd.Env = []string{"DATABASE_URL=" + s.DatabaseURL}
	return cmd
}

// mustRunCommand runs one operator command and fails the test unless it
// exits cleanly. It returns the command's output.
func mustRunCommand(t *testing.T, s *Stack, name string, args ...string) string {
	t.Helper()
	out, err := runCommand(t, s, name, args...)
	if err != nil {
		t.Fatalf("%s %v: %v\n%s", name, args, err, out)
	}
	return out
}

// reserveAtBody reserves at an explicitly observed product revision.
func reserveAtBody(storeID, productID string, qty int, priceVersion int64) string {
	return fmt.Sprintf(`{"store_id":%q,"product_id":%q,"qty":%d,"price_version":%d}`,
		storeID, productID, qty, priceVersion)
}

func readFile(t *testing.T, name string) string {
	t.Helper()
	raw, err := os.ReadFile(name)
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}
