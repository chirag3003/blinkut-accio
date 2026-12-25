package integration

import (
	"fmt"
	"mime"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/santhosh-tekuri/jsonschema/v6"
	"gopkg.in/yaml.v3"
)

// openAPI is docs/openapi.yaml with its schemas translated to JSON Schema.
var openAPI = sync.OnceValues(func() (map[string]any, error) {
	raw, err := os.ReadFile("../../docs/openapi.yaml")
	if err != nil {
		return nil, err
	}
	var doc map[string]any
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		return nil, err
	}
	openAPIToJSONSchema(doc)
	return doc, nil
})

// openAPISchema compiles the schema at a JSON pointer of the document once.
var openAPISchema = func() func(doc map[string]any, pointer string) (*jsonschema.Schema, error) {
	var mu sync.Mutex
	compiled := make(map[string]*jsonschema.Schema)
	return func(doc map[string]any, pointer string) (*jsonschema.Schema, error) {
		mu.Lock()
		defer mu.Unlock()
		if schema := compiled[pointer]; schema != nil {
			return schema, nil
		}
		compiler := jsonschema.NewCompiler()
		compiler.AssertFormat()
		if err := compiler.AddResource("openapi.json", doc); err != nil {
			return nil, err
		}
		schema, err := compiler.Compile("openapi.json#" + (&url.URL{Path: pointer}).EscapedPath())
		if err == nil {
			compiled[pointer] = schema
		}
		return schema, err
	}
}()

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
	validateOpenAPIMessage(t, path, method, status, nil, body)
}

// validateOpenAPIMessage fails the test unless docs/openapi.yaml documents the
// status for this operation and the body, its type and the headers match. path
// is the documented one, with its placeholders. A nil header is not checked.
func validateOpenAPIMessage(t *testing.T, path, method string, status int, header http.Header, body string) {
	t.Helper()
	if err := checkOpenAPI(path, method, status, header, body); err != nil {
		t.Fatalf("%s %s answered %d against OpenAPI: %v\n%s", method, path, status, err, body)
	}
}

func checkOpenAPI(path, method string, status int, header http.Header, body string) error {
	doc, err := openAPI()
	if err != nil {
		return err
	}
	pointer := "/paths/" + pointerToken(path) + "/" + strings.ToLower(method) + "/responses/" + strconv.Itoa(status)
	response, pointer := openAPINode(doc, pointer)
	if response == nil {
		return fmt.Errorf("the status is not documented")
	}
	documented, _ := response["headers"].(map[string]any)
	for name := range documented {
		if header == nil {
			break
		}
		spec, at := openAPINode(doc, pointer+"/headers/"+name)
		value := header.Get(name)
		if value == "" {
			if spec["required"] == true {
				return fmt.Errorf("header %s is missing", name)
			}
			continue
		}
		schema, err := openAPISchema(doc, at+"/schema")
		if err != nil {
			return err
		}
		var typed any = value
		if number, err := strconv.ParseInt(value, 10, 64); err == nil {
			typed = number
		}
		if err := schema.Validate(typed); err != nil {
			return fmt.Errorf("header %s: %w", name, err)
		}
	}

	content, _ := response["content"].(map[string]any)
	if len(content) == 0 {
		if body != "" {
			return fmt.Errorf("the documented response has no body")
		}
		return nil
	}
	kind := "application/json"
	if header != nil {
		if kind, _, err = mime.ParseMediaType(header.Get("Content-Type")); err != nil {
			return fmt.Errorf("content type: %w", err)
		}
	}
	if content[kind] == nil {
		return fmt.Errorf("content type %s is not documented", kind)
	}
	if kind != "application/json" {
		return nil
	}
	schema, err := openAPISchema(doc, pointer+"/content/"+pointerToken(kind)+"/schema")
	if err != nil {
		return err
	}
	payload, err := jsonschema.UnmarshalJSON(strings.NewReader(body))
	if err != nil {
		return err
	}
	return schema.Validate(payload)
}

// openAPINode returns the object at a pointer, following one reference, and
// where it is defined.
func openAPINode(doc map[string]any, pointer string) (map[string]any, string) {
	node := doc
	for _, token := range strings.Split(pointer, "/")[1:] {
		node, _ = node[strings.NewReplacer("~1", "/", "~0", "~").Replace(token)].(map[string]any)
	}
	if ref, ok := node["$ref"].(string); ok {
		return openAPINode(doc, strings.TrimPrefix(ref, "#"))
	}
	return node, pointer
}

func pointerToken(s string) string {
	return strings.NewReplacer("~", "~0", "/", "~1").Replace(s)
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

// openAPIOperation finds the documented path that a request path belongs to. An
// exact match wins over one with placeholders.
func openAPIOperation(t *testing.T, requestPath string) string {
	t.Helper()
	doc, err := openAPI()
	if err != nil {
		t.Fatal(err)
	}
	paths := doc["paths"].(map[string]any)
	if paths[requestPath] != nil {
		return requestPath
	}
	segments := strings.Split(requestPath, "/")
	for path := range paths {
		documented := strings.Split(path, "/")
		if slices.EqualFunc(documented, segments, func(want, got string) bool {
			return want == got || strings.HasPrefix(want, "{")
		}) {
			return path
		}
	}
	t.Fatalf("OpenAPI has no path for %s", requestPath)
	return ""
}

// validateLive checks a response that came through a real HTTP client.
func validateLive(t *testing.T, resp *http.Response, body []byte) (operation string) {
	t.Helper()
	path := openAPIOperation(t, resp.Request.URL.EscapedPath())
	validateOpenAPIMessage(t, path, resp.Request.Method, resp.StatusCode, resp.Header, string(body))
	return resp.Request.Method + " " + path
}
