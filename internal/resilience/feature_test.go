package resilience

import "testing"

func TestOnlyASignalledUnavailabilityIsDeliberate(t *testing.T) {
	for _, c := range []struct {
		status       int
		header, body string
		want         bool
	}{
		{503, "", `{"code":"WAITING_ROOM_UNAVAILABLE"}`, true},
		{503, "", `{"code":"PRICE_SYNC_PENDING"}`, true},
		{503, "true", `{"code":"SERVICE_UNAVAILABLE"}`, true},
		{503, "", `{"code":"SERVICE_UNAVAILABLE"}`, false},
		{503, "", "upstream connect error", false},
		{500, "true", `{"code":"WAITING_ROOM_UNAVAILABLE"}`, false},
	} {
		if got := IsFeatureOff(c.status, c.header, []byte(c.body)); got != c.want {
			t.Errorf("%d %q %s: %v", c.status, c.header, c.body, got)
		}
	}
}
