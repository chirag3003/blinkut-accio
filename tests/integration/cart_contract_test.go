package integration

import (
	"net/http"
	"os"
	"strconv"
	"strings"
	"testing"

	"github.com/santhosh-tekuri/jsonschema/v6"
	"gopkg.in/yaml.v3"
)

func validateCartResponse(t *testing.T, method string, status int, body string) {
	t.Helper()
	raw, err := os.ReadFile("../../docs/openapi.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var spec struct {
		Paths map[string]map[string]yaml.Node `yaml:"paths"`
	}
	if err := yaml.Unmarshal(raw, &spec); err != nil {
		t.Fatal(err)
	}
	path := "/api/cart"
	if method != http.MethodGet {
		path += "/reservations/{id}"
	}
	node, ok := spec.Paths[path][strings.ToLower(method)]
	if !ok {
		t.Fatalf("OpenAPI is missing %s %s", method, path)
	}
	var operation struct {
		Responses map[string]struct {
			Content map[string]struct {
				Schema map[string]any `yaml:"schema"`
			} `yaml:"content"`
		} `yaml:"responses"`
	}
	if err := node.Decode(&operation); err != nil {
		t.Fatal(err)
	}
	response, ok := operation.Responses[strconv.Itoa(status)]
	if !ok {
		t.Fatalf("OpenAPI is missing %d for %s %s", status, method, path)
	}
	if status == http.StatusNoContent {
		if len(response.Content) != 0 || body != "" {
			t.Fatal("expected an empty 204 response")
		}
		return
	}
	if status != http.StatusOK {
		return
	}

	schema := response.Content["application/json"].Schema
	if schema == nil {
		t.Fatalf("OpenAPI is missing the 200 JSON schema for %s %s", method, path)
	}
	const name = "cart-response.json"
	compiler := jsonschema.NewCompiler()
	compiler.AssertFormat()
	if err := compiler.AddResource(name, schema); err != nil {
		t.Fatal(err)
	}
	compiled, err := compiler.Compile(name)
	if err != nil {
		t.Fatal(err)
	}
	payload, err := jsonschema.UnmarshalJSON(strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if err := compiled.Validate(payload); err != nil {
		t.Fatalf("cart response violates OpenAPI: %v\n%s", err, body)
	}
}
