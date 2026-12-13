package emulator

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// fakeProm answers every instant query with the value of the first rule whose key
// the query contains; queries matching no rule get an empty result.
func fakeProm(t *testing.T, loadStatus string, rules [][2]string) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/loadgen/status" {
			_, _ = w.Write([]byte(loadStatus))
			return
		}
		q := r.URL.Query().Get("query")
		for _, kv := range rules {
			if k, v := kv[0], kv[1]; strings.Contains(q, k) {
				_, _ = w.Write([]byte(`{"data":{"result":[{"value":[0,"` + v + `"]}]}}`))
				return
			}
		}
		_, _ = w.Write([]byte(`{"data":{"result":[]}}`))
	}))
	t.Cleanup(srv.Close)
	return srv
}

func summaryFor(t *testing.T, srv *httptest.Server, format string) (int, string) {
	t.Helper()
	e := New(Config{LoadgenURL: srv.URL + "/loadgen", PromURL: srv.URL}, nil, nil)
	rec := httptest.NewRecorder()
	e.dropSummary(rec, httptest.NewRequest(http.MethodGet, "/ops/drop-summary"+format, nil))
	return rec.Code, rec.Body.String()
}

func TestDropSummaryPasses(t *testing.T) {
	start := time.Now().Add(-3 * time.Minute).UTC().Format(time.RFC3339)
	end := time.Now().Add(-time.Minute).UTC().Format(time.RFC3339)
	status := `{"running":false,"started_at":"` + start + `","ended_at":"` + end + `","profile":{"rps":3000},
		"now":{"throttled_pct":0.2,"counts":{"timeout":0,"error":0}},"history":[{"target_rps":3000,"actual_rps":2990,"p99_ms":120,"server_p99_ms":90},{"target_rps":1500,"actual_rps":9000}]}`
	srv := fakeProm(t, status, [][2]string{
		{"topk", ""},
		{"histogram_quantile", "0.21"},
		{`result="error"`, "0"},
		{`result=~"held|sold_out|error"`, "100000"},
		{"reconciliation_findings", "0"},
		{"dead_lettered_total", "0"},
		{"load_shed_total", "12"},
		{"kafka_consumer_record_age_seconds", "1.5"},
		{"spec_min_replicas", "6"},
		{"avg_over_time", "6"},
		{"replicas_available", "6"},
		{"process_cpu_seconds_total", "3"},
		{"resource_limits", "1"},
	})
	code, body := summaryFor(t, srv, "")
	if code != 200 {
		t.Fatalf("code %d: %s", code, body)
	}
	var s Summary
	if err := json.Unmarshal([]byte(body), &s); err != nil {
		t.Fatal(err)
	}
	if s.Verdict != "pass" {
		t.Fatalf("verdict %s: %+v", s.Verdict, s.Rows)
	}
	// 2,990 rps using 3 cores → 997 rps per core; 8 pods at 1 core each.
	if got := s.Capacity[2].Actual; got != "≈ 7973 rps" {
		t.Fatalf("estimate at 8 pods: %s", got)
	}
	_, text := summaryFor(t, srv, "?format=text")
	if !strings.Contains(text, "Drop summary: PASS") || !strings.Contains(text, "Estimate at 6 pods") {
		t.Fatalf("text:\n%s", text)
	}
}

func TestDropSummaryFailsAndReportsMissingData(t *testing.T) {
	start := time.Now().Add(-time.Minute).UTC().Format(time.RFC3339)
	status := `{"running":true,"started_at":"` + start + `","profile":{"rps":3000},
		"now":{"throttled_pct":4,"counts":{"timeout":7,"error":1}},"history":[{"actual_rps":2000}]}`
	srv := fakeProm(t, status, [][2]string{{"reconciliation_findings", "2"}, {"topk", "2.5"}})
	_, body := summaryFor(t, srv, "")
	var s Summary
	if err := json.Unmarshal([]byte(body), &s); err != nil {
		t.Fatal(err)
	}
	fails := 0
	for _, r := range s.Rows {
		if r.Verdict == "fail" {
			fails++
		}
	}
	// rate, throttling, p99 (no data), timeouts, three findings, dead letters and pods at T-0 (no data)
	if s.Verdict != "fail" || fails != 9 {
		t.Fatalf("verdict %s, %d failing rows: %+v", s.Verdict, fails, s.Rows)
	}
	if slow := s.Rows[7]; slow.Item != "Slowest dependency (p99)" || !strings.HasSuffix(slow.Actual, "2500 ms") {
		t.Fatalf("slowest dependency row: %+v", slow)
	}
	if s.Capacity[0].Actual != "not enough data" {
		t.Fatalf("capacity: %+v", s.Capacity)
	}
}

func TestDropSummaryBeforeAnyRun(t *testing.T) {
	srv := fakeProm(t, `{"running":false}`, nil)
	if code, _ := summaryFor(t, srv, ""); code != 404 {
		t.Fatalf("code %d", code)
	}
	bad := httptest.NewServer(http.NotFoundHandler())
	t.Cleanup(bad.Close)
	if code, _ := summaryFor(t, bad, ""); code != 502 {
		t.Fatalf("code %d", code)
	}
}
