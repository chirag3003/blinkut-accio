// Package docs makes the published contracts available to the services.
package docs

import _ "embed"

//go:embed events.schema.json
var EventSchema []byte
