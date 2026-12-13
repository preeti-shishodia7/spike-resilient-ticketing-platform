// Package config reads settings from environment variables with defaults.
package config

import (
	"os"
	"strconv"
	"time"
)

// String returns the variable k, or d when it is unset or empty.
func String(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}

// Int returns the variable k as an int, or d when it is unset or not a number.
func Int(k string, d int) int {
	if v, err := strconv.Atoi(os.Getenv(k)); err == nil {
		return v
	}
	return d
}

// Int32 returns the variable k as an int32, or d when it is unset, not a number or out of range.
func Int32(k string, d int32) int32 {
	if v, err := strconv.ParseInt(os.Getenv(k), 10, 32); err == nil {
		return int32(v)
	}
	return d
}

// Float returns the variable k as a float64, or d when it is unset or not a number.
func Float(k string, d float64) float64 {
	if v, err := strconv.ParseFloat(os.Getenv(k), 64); err == nil {
		return v
	}
	return d
}

// Seconds returns the variable k, a whole number of seconds, as a duration.
func Seconds(k string, d time.Duration) time.Duration {
	if v, err := strconv.Atoi(os.Getenv(k)); err == nil {
		return time.Duration(v) * time.Second
	}
	return d
}

// Uint32 returns the env var as a uint32, or d.
func Uint32(k string, d uint32) uint32 {
	if v, err := strconv.ParseUint(os.Getenv(k), 10, 32); err == nil {
		return uint32(v)
	}
	return d
}

// Uint8 returns the env var as a uint8, or d.
func Uint8(k string, d uint8) uint8 {
	if v, err := strconv.ParseUint(os.Getenv(k), 10, 8); err == nil {
		return uint8(v)
	}
	return d
}
