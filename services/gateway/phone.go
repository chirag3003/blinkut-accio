package main

import (
	"errors"
	"strings"
)

var errInvalidPhone = errors.New("invalid phone number")

// normalizePhone returns the E.164 form of a phone number. It accepts common
// separators, a 00 international prefix and, because Blinkut serves India,
// a bare ten-digit Indian mobile number.
func normalizePhone(raw string) (string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" || len(raw) > 32 {
		return "", errInvalidPhone
	}
	var b strings.Builder
	for i, r := range raw {
		switch {
		case r >= '0' && r <= '9':
			b.WriteRune(r)
		case r == '+' && i == 0:
			b.WriteRune(r)
		case r == ' ' || r == '-' || r == '(' || r == ')' || r == '.':
		default:
			return "", errInvalidPhone
		}
	}
	n := b.String()
	switch {
	case strings.HasPrefix(n, "+"):
	case strings.HasPrefix(n, "00"):
		n = "+" + n[2:]
	case len(n) == 10 && isIndianMobile(n):
		n = "+91" + n
	default:
		return "", errInvalidPhone
	}
	digits := n[1:]
	if len(digits) < 8 || len(digits) > 15 || digits[0] == '0' {
		return "", errInvalidPhone
	}
	if national, ok := strings.CutPrefix(digits, "91"); ok && (len(national) != 10 || !isIndianMobile(national)) {
		return "", errInvalidPhone
	}
	return n, nil
}

func isIndianMobile(national string) bool {
	return national[0] >= '6' && national[0] <= '9'
}
