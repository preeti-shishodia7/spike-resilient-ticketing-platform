package main

import (
	"context"
	"net/http/httptest"
	"testing"
)

func TestGitServerRefusesOtherPaths(t *testing.T) {
	h, err := gitServer(context.Background(), t.TempDir())
	if err != nil {
		t.Skip("git not installed:", err)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/etc/passwd", nil))
	if rec.Code != 404 {
		t.Fatalf("got %d", rec.Code)
	}
}
