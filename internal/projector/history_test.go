package projector

import "testing"

// RabbitMQ delivers no offset gaps on demand, so this is tested here.
func TestAnOffsetGapAloneIsNotLostHistory(t *testing.T) {
	for _, tt := range []struct {
		name       string
		checkpoint int64
		offsets    []int64
		oldest     int64
		empty      bool
		want       bool
	}{
		{name: "no gap", checkpoint: 4, offsets: []int64{5, 6, 7}, oldest: 6},
		{name: "a gap in retained history", checkpoint: 4, offsets: []int64{5, 9}, oldest: 0},
		{name: "a gap that retention stops at", checkpoint: 4, offsets: []int64{5, 9}, oldest: 6},
		{name: "a gap that retention made", checkpoint: 4, offsets: []int64{5, 9}, oldest: 9, want: true},
		{name: "a gap before the batch", checkpoint: 4, offsets: []int64{9}, oldest: 8, want: true},
		{name: "a redelivered start", checkpoint: 4, offsets: []int64{3, 4, 5}, oldest: 5},
		{name: "no answer about the oldest", checkpoint: 4, offsets: []int64{9}, empty: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got, _, err := removed(tt.checkpoint, tt.offsets, func() (int64, bool, error) {
				return tt.oldest, !tt.empty, nil
			})
			if err != nil || got != tt.want {
				t.Fatalf("lost = %t, %v; want %t", got, err, tt.want)
			}
		})
	}
}
