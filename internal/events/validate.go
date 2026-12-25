package events

import (
	"bytes"
	"sync"

	"blinkut/docs"

	"github.com/santhosh-tekuri/jsonschema/v6"
)

var schema = sync.OnceValue(func() *jsonschema.Schema {
	doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(docs.EventSchema))
	if err != nil {
		panic(err)
	}
	c := jsonschema.NewCompiler()
	c.AssertFormat()
	if err := c.AddResource("events.schema.json", doc); err != nil {
		panic(err)
	}
	return c.MustCompile("events.schema.json")
})

// Validate checks a complete envelope, its data included, against
// docs/events.schema.json.
func Validate(payload []byte) error {
	event, err := jsonschema.UnmarshalJSON(bytes.NewReader(payload))
	if err != nil {
		return err
	}
	return schema().Validate(event)
}
