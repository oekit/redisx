package ttl

import (
	"testing"
	"time"
)

func TestMillisClamp(t *testing.T) {
	cases := []struct {
		in   time.Duration
		want int64
	}{
		{time.Nanosecond, 1},
		{500 * time.Microsecond, 1},
		{time.Millisecond, 1},
		{2 * time.Millisecond, 2},
		{24 * time.Hour, 86_400_000},
		{0, 1},
		{-time.Second, 1},
	}
	for _, c := range cases {
		if got := Millis(c.in); got != c.want {
			t.Errorf("Millis(%v) = %d, want %d", c.in, got, c.want)
		}
	}
}
