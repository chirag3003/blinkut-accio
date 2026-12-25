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
	path := "/api/cart"
	if method != http.MethodGet {
		path += "/reservations/{id}"
	}
	validateOpenAPIResponse(t, path, method, status, body)
}

func validateOpenAPIResponse(t *testing.T, path, method string, status int, body string) {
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
	const name = "response.json"
	compiler := jsonschema.NewCompiler()
	compiler.AssertFormat()
	if err := compiler.AddResource(name, openAPIToJSONSchema(schema)); err != nil {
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
		t.Fatalf("%s %s response violates OpenAPI: %v\n%s", method, path, err, body)
	}
}

// Translate the OpenAPI 3.0 keywords that differ from current JSON Schema.
func openAPIToJSONSchema(node any) any {
	switch node := node.(type) {
	case map[string]any:
		if kind, ok := node["type"].(string); ok && node["nullable"] == true {
			node["type"] = []any{kind, "null"}
		}
		if exclusive, ok := node["exclusiveMinimum"].(bool); ok {
			delete(node, "exclusiveMinimum")
			if minimum, ok := node["minimum"]; exclusive && ok {
				node["exclusiveMinimum"] = minimum
			}
		}
		for key, value := range node {
			node[key] = openAPIToJSONSchema(value)
		}
	case []any:
		for i, value := range node {
			node[i] = openAPIToJSONSchema(value)
		}
	}
	return node
}
