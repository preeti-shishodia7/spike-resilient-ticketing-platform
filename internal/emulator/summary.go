package emulator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"ticketing/internal/platform/httpx"
)

// Row is one line of the drop summary.
type Row struct {
	Item    string `json:"item"`
	Target  string `json:"target"`
	Actual  string `json:"actual"`
	Verdict string `json:"verdict"` // pass | fail | info
}

// Summary is the drop summary: targets against what the last load-test run achieved.
type Summary struct {
	From     time.Time `json:"from"`
	To       time.Time `json:"to"`
	Verdict  string    `json:"verdict"` // pass when every checked row passes
	Rows     []Row     `json:"rows"`
	Capacity []Row     `json:"capacity"` // estimates, not measurements
}

type loadStatus struct {
	Running   bool       `json:"running"`
	StartedAt *time.Time `json:"started_at"`
	EndedAt   *time.Time `json:"ended_at"`
	Profile   struct {
		RPS int `json:"rps"`
	} `json:"profile"`
	Now struct {
		Throttled float64          `json:"throttled_pct"`
		Counts    map[string]int64 `json:"counts"`
		Sent      int64            `json:"sent"`
	} `json:"now"`
	History []struct {
		TargetRPS int     `json:"target_rps"`
		ActualRPS float64 `json:"actual_rps"`
		P99       float64 `json:"p99_ms"`
		ServerP99 float64 `json:"server_p99_ms"`
	} `json:"history"`
}

const reserveRoute = `route="POST /v1/events/{event_id}/holds"`

// The targets (docs/01 and docs/04; local figures are assumptions sized for the laptop VM).
const (
	targetP99Ms        = 500
	targetAvailability = 99.95
	targetLagSec       = 30
	hpaCPUTarget       = 0.60
)

func (e *Emulator) dropSummary(w http.ResponseWriter, r *http.Request) {
	s, err := e.summarize(r.Context())
	switch {
	case errors.Is(err, errNoRun):
		httpx.Error(w, 404, "NO_RUN_YET")
	case err != nil:
		httpx.Error(w, 502, err.Error())
	case r.URL.Query().Get("format") == "text":
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		_, _ = io.WriteString(w, s.Text())
	default:
		httpx.WriteJSON(w, 200, s)
	}
}

// Text renders the summary as an aligned table for a terminal.
func (s Summary) Text() string {
	var b strings.Builder
	mark := map[string]string{"pass": "PASS", "fail": "FAIL", "info": "    "}
	fmt.Fprintf(&b, "Drop summary: %s  (%s → %s)\n", strings.ToUpper(s.Verdict), s.From.Format(time.TimeOnly), s.To.Format(time.TimeOnly))
	for _, r := range s.Rows {
		fmt.Fprintf(&b, "  %s  %-32s %-22s %s\n", mark[r.Verdict], r.Item, r.Target, r.Actual)
	}
	b.WriteString("Capacity hint (estimate):\n")
	for _, r := range s.Capacity {
		fmt.Fprintf(&b, "        %-32s %-22s %s\n", r.Item, r.Target, r.Actual)
	}
	return b.String()
}

var errNoRun = errors.New("no load-test run yet")

func (e *Emulator) summarize(ctx context.Context) (Summary, error) {
	var ls loadStatus
	if err := e.getJSON(ctx, e.cfg.LoadgenURL+"/status", &ls); err != nil {
		return Summary{}, err
	}
	if ls.StartedAt == nil {
		return Summary{}, errNoRun
	}
	from, to := *ls.StartedAt, time.Now().UTC()
	if ls.EndedAt != nil && ls.EndedAt.After(from) {
		to = *ls.EndedAt
	}
	win := max(int(to.Sub(from).Seconds()), 10)
	W := strconv.Itoa(win) + "s"
	q := func(expr string, at time.Time) float64 { return e.promValue(ctx, expr, at) }

	// Sustained rate: the mean over the seconds the profile was at its peak (a burst catching
	// up after a stall would overstate a maximum).
	peak, n, worstClient, worstServer := 0.0, 0, 0.0, 0.0
	for _, h := range ls.History {
		if h.TargetRPS >= ls.Profile.RPS {
			peak, n = peak+h.ActualRPS, n+1
		}
		worstClient, worstServer = max(worstClient, h.P99), max(worstServer, h.ServerP99)
	}
	if n > 0 {
		peak /= float64(n)
	}
	slowName, slowP99 := e.slowestDependency(ctx, W, to)
	p99 := 1000 * q(`histogram_quantile(0.99, sum by (le) (increase(http_request_duration_seconds_bucket{`+reserveRoute+`}[`+W+`])))`, to)
	errs := q(`sum(increase(reservations_total{result="error"}[`+W+`])) or vector(0)`, to)
	all := q(`sum(increase(reservations_total{result=~"held|sold_out|error"}[`+W+`]))`, to)
	avail := 100.0
	if all > 0 {
		avail = 100 * (1 - errs/all)
	}
	shed := q(`sum(increase(load_shed_total{app="purchase-service"}[`+W+`])) or vector(0)`, to)
	finding := func(check string) float64 {
		return q(`max_over_time(max(reconciliation_findings{check="`+check+`"})[`+W+`:15s])`, to)
	}
	dead := q(`sum(increase(dead_lettered_total[`+W+`])) or vector(0)`, to)
	lag := q(`max_over_time(max(kafka_consumer_record_age_seconds)[`+W+`:5s])`, to)
	podsAtStart := q(`max(kube_deployment_status_replicas_available{deployment="purchase-service"})`, from)
	floorAtStart := q(`max(kube_horizontalpodautoscaler_spec_min_replicas{horizontalpodautoscaler="purchase-service"})`, from)
	podsPeak := q(`max_over_time(max(kube_deployment_status_replicas_available{deployment="purchase-service"})[`+W+`:5s])`, to)
	podsAvg := q(`avg_over_time(max(kube_deployment_status_replicas_available{deployment="purchase-service"})[`+W+`:5s])`, to)
	// The process's own CPU counter: cAdvisor series are incomplete on some runtimes (k3s on Docker).
	cores := q(`sum(rate(process_cpu_seconds_total{app="purchase-service"}[`+W+`]))`, to)
	limitCores := q(`max(kube_pod_container_resource_limits{namespace="ticketing",container="api",resource="cpu",pod=~"purchase-service-.*"})`, to)
	timeouts, failures := ls.Now.Counts["timeout"], ls.Now.Counts["error"]

	rows := []Row{
		check("Sustained rate at peak", fmt.Sprintf("%d rps", ls.Profile.RPS), fmt.Sprintf("%.0f rps", peak), peak >= 0.95*float64(ls.Profile.RPS)),
		check("Generator was not the limit", "throttled < 1%", fmt.Sprintf("%.1f%%", ls.Now.Throttled), ls.Now.Throttled < 1),
		check("Reserve p99 (server)", fmt.Sprintf("< %d ms", targetP99Ms), ms(p99), !math.IsNaN(p99) && p99 < targetP99Ms),
		info("Worst 1 s p99: client / server", "client ≈ server", fmt.Sprintf("%.0f / %.0f ms", worstClient, worstServer)),
		check("Reservation availability", fmt.Sprintf("≥ %.2f%%", targetAvailability), fmt.Sprintf("%.3f%%", avail), avail >= targetAvailability),
		check("Client timeouts and errors", "0", fmt.Sprintf("%d timeouts, %d errors", timeouts, failures), timeouts+failures == 0),
		info("Load shed (503)", "only above capacity", num(shed)),
		info("Slowest dependency (p99)", "the bottleneck, if any", slowName+" "+ms(slowP99)),
		check("Oversold units", "0", num(finding("oversold_units")), finding("oversold_units") == 0),
		check("Orders charged twice", "0", num(finding("orders_charged_twice")), finding("orders_charged_twice") == 0),
		check("Payments without an order", "0", num(finding("payments_without_order")), finding("payments_without_order") == 0),
		check("Dead-lettered messages", "0", num(dead), dead == 0),
		check("Consumer lag age (max)", fmt.Sprintf("< %d s", targetLagSec), secs(lag), math.IsNaN(lag) || lag < targetLagSec),
		check("Pods ready at T-0", fmt.Sprintf("≥ floor %s", num(floorAtStart)), num(podsAtStart), podsAtStart >= floorAtStart),
		info("Pods at peak", "≤ HPA max", num(podsPeak)),
	}
	out := Summary{From: from, To: to, Verdict: "pass", Rows: rows}
	for _, r := range rows {
		if r.Verdict == "fail" {
			out.Verdict = "fail"
		}
	}
	out.Capacity = capacityHint(peak, podsAvg, cores, limitCores)
	return out, nil
}

// capacityHint estimates the rate at 6 and 8 pods from the measured rate per CPU core,
// each pod running at its CPU limit. Linear in pods, which the shared laptop VM may not allow.
func capacityHint(peakRPS, pods, cores, limitCores float64) []Row {
	if !(pods > 0 && cores > 0 && limitCores > 0 && peakRPS > 0) { // also false for NaN
		return []Row{info("Capacity hint", "—", "not enough data")}
	}
	perCore := peakRPS / cores
	rows := []Row{info("Measured", "", fmt.Sprintf("%.0f rps on %.1f pods using %.2f cores (%.0f rps per core)", peakRPS, pods, cores, perCore))}
	for _, n := range []int{6, 8} {
		rows = append(rows, info(fmt.Sprintf("Estimate at %d pods", n), fmt.Sprintf("%.2g cores each", limitCores), fmt.Sprintf("≈ %.0f rps", perCore*float64(n)*limitCores)))
	}
	return append(rows, info("Assumption", "", "linear in pods; the 6-CPU VM is shared by every pod and may cap it first"))
}

// slowestDependency names the dependency call with the highest p99 over the run.
func (e *Emulator) slowestDependency(ctx context.Context, window string, at time.Time) (string, float64) {
	var res struct {
		Data struct {
			Result []struct {
				Metric map[string]string `json:"metric"`
				Value  [2]any            `json:"value"`
			} `json:"result"`
		} `json:"data"`
	}
	expr := `topk(1, histogram_quantile(0.99, sum by (le, app, dep, op) (increase(dependency_duration_seconds_bucket[` + window + `]))))`
	u := e.cfg.PromURL + "/api/v1/query?" + url.Values{"query": {expr}, "time": {strconv.FormatInt(at.Unix(), 10)}}.Encode()
	if err := e.getJSON(ctx, u, &res); err != nil || len(res.Data.Result) == 0 {
		return "none", math.NaN()
	}
	r := res.Data.Result[0]
	str, _ := r.Value[1].(string)
	v, err := strconv.ParseFloat(str, 64)
	if err != nil {
		return "none", math.NaN()
	}
	return r.Metric["app"] + " → " + r.Metric["dep"] + " " + r.Metric["op"], 1000 * v
}

func check(item, target, actual string, ok bool) Row {
	return Row{Item: item, Target: target, Actual: actual, Verdict: map[bool]string{true: "pass", false: "fail"}[ok]}
}

func info(item, target, actual string) Row {
	return Row{Item: item, Target: target, Actual: actual, Verdict: "info"}
}

func num(v float64) string {
	if math.IsNaN(v) {
		return "no data"
	}
	return strconv.FormatFloat(math.Round(v), 'f', 0, 64)
}

func secs(v float64) string {
	if math.IsNaN(v) {
		return "no data"
	}
	return fmt.Sprintf("%.1f s", v)
}

func ms(v float64) string {
	if math.IsNaN(v) {
		return "no data"
	}
	return fmt.Sprintf("%.0f ms", v)
}

func (e *Emulator) getJSON(ctx context.Context, u string, v any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return err
	}
	resp, err := e.client.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%s: HTTP %d", u, resp.StatusCode)
	}
	return json.NewDecoder(resp.Body).Decode(v)
}

// promValue runs an instant query; NaN when Prometheus has no answer.
func (e *Emulator) promValue(ctx context.Context, expr string, at time.Time) float64 {
	var res struct {
		Data struct {
			Result []struct {
				Value [2]any `json:"value"`
			} `json:"result"`
		} `json:"data"`
	}
	u := e.cfg.PromURL + "/api/v1/query?" + url.Values{"query": {expr}, "time": {strconv.FormatInt(at.Unix(), 10)}}.Encode()
	if err := e.getJSON(ctx, u, &res); err != nil || len(res.Data.Result) == 0 {
		return math.NaN()
	}
	s, _ := res.Data.Result[0].Value[1].(string)
	v, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return math.NaN()
	}
	return v
}
