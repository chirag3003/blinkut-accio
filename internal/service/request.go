package service

import (
	"bytes"
	"encoding/json"
	"io"
	"strings"
	"unicode/utf8"
)

// DecodeStrictJSON decodes a body of one JSON value without unknown fields.
func DecodeStrictJSON(body []byte, dst any) error {
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		return io.ErrUnexpectedEOF
	}
	return nil
}

// HasNullField catches fields sent as null, which decode as if omitted. The
// contract allows null for none, and a null coordinate is still a selector.
func HasNullField(object []byte) bool {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(object, &fields); err != nil {
		return true
	}
	for _, value := range fields {
		if string(value) == "null" {
			return true
		}
	}
	return false
}

// Storable reports whether PostgreSQL accepts s as TEXT.
func Storable(s string) bool {
	return utf8.ValidString(s) && !strings.ContainsRune(s, 0)
}
