package config

import (
	"testing"
	"time"
)

func TestConfig(t *testing.T) {
	t.Setenv("S", "x")
	t.Setenv("I", "7")
	t.Setenv("BAD", "nope")
	t.Setenv("F", "0.5")
	t.Setenv("BIG", "99999999999")
	tests := []struct {
		name string
		got  any
		want any
	}{
		{"string set", String("S", "d"), "x"},
		{"string unset", String("UNSET", "d"), "d"},
		{"int set", Int("I", 1), 7},
		{"int bad", Int("BAD", 1), 1},
		{"int32 set", Int32("I", 1), int32(7)},
		{"int32 out of range", Int32("BIG", 3), int32(3)},
		{"uint32 set", Uint32("I", 1), uint32(7)},
		{"uint32 out of range", Uint32("BIG", 3), uint32(3)},
		{"uint8 set", Uint8("I", 1), uint8(7)},
		{"uint8 out of range", Uint8("BIG", 3), uint8(3)},
		{"float set", Float("F", 1), 0.5},
		{"float bad", Float("BAD", 1.5), 1.5},
		{"seconds set", Seconds("I", time.Second), 7 * time.Second},
		{"seconds bad", Seconds("BAD", time.Second), time.Second},
	}
	for _, tt := range tests {
		if tt.got != tt.want {
			t.Errorf("%s: got %v, want %v", tt.name, tt.got, tt.want)
		}
	}
}
