// Load test for the reservation check: many buyers race for a small stock.
// It checks the strict guarantees, not only the speed: zero oversell, idempotent
// retries return the same hold, and unpaid holds come back to the pool.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"math/rand/v2"
	"net/http"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

type stats struct {
	Total, Available, Held, Sold, Oversold int
	InvariantOK                            bool `json:"invariant_ok"`
}

func main() {
	url := flag.String("url", "http://localhost:18080", "reservation-check base URL")
	stock := flag.Int("stock", 5000, "units on sale")
	buyers := flag.Int("buyers", 50000, "reservation attempts (one buyer each)")
	conc := flag.Int("c", 200, "concurrent connections")
	payRatio := flag.Float64("pay", 0.8, "share of holds that get confirmed; the rest expire")
	holdTTL := flag.Duration("hold-ttl", 5*time.Second, "hold TTL configured on the server")
	flag.Parse()

	client := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{MaxIdleConnsPerHost: *conc}}
	post(client, fmt.Sprintf("%s/reset?stock=%d", *url, *stock), nil, "")
	fmt.Printf("\n▶ flash sale: %d buyers → %d units, %d concurrent\n", *buyers, *stock, *conc)

	var (
		mu                                       sync.Mutex
		lat                                      []time.Duration
		held, soldOut, replayOK, replayBad, errs atomic.Int64
		confirmed, expired                       atomic.Int64
	)
	jobs := make(chan int)
	var wg sync.WaitGroup
	start := time.Now()
	for range *conc {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				user, key := fmt.Sprintf("u%d", i), fmt.Sprintf("k%d", i)
				body := map[string]any{"user_id": user, "qty": 1}
				t := time.Now()
				code, res := post(client, *url+"/v1/events/check/holds", body, key)
				mu.Lock()
				lat = append(lat, time.Since(t))
				mu.Unlock()
				switch code {
				case 201:
					held.Add(1)
					hold := res["hold_id"]
					// 10% of buyers "retry on timeout": same key must give the same hold.
					if rand.Float64() < 0.1 {
						if _, again := post(client, *url+"/v1/events/check/holds", body, key); again["hold_id"] == hold {
							replayOK.Add(1)
						} else {
							replayBad.Add(1)
						}
					}
					if rand.Float64() < *payRatio {
						if c, _ := post(client, fmt.Sprintf("%s/confirm/%v", *url, hold), nil, ""); c == 200 {
							confirmed.Add(1)
						}
					} else {
						expired.Add(1)
					}
				case 409:
					soldOut.Add(1)
				default:
					errs.Add(1)
				}
			}
		}()
	}
	for i := range *buyers {
		jobs <- i
	}
	close(jobs)
	wg.Wait()
	elapsed := time.Since(start)

	slices.Sort(lat)
	pct := func(p float64) time.Duration { return lat[int(float64(len(lat)-1)*p)] }
	fmt.Printf("  throughput     %.0f req/s over %s\n", float64(len(lat))/elapsed.Seconds(), elapsed.Round(time.Millisecond))
	fmt.Printf("  latency        p50 %s   p95 %s   p99 %s\n", pct(.5), pct(.95), pct(.99))
	fmt.Printf("  holds granted  %d   sold out %d   errors %d\n", held.Load(), soldOut.Load(), errs.Load())
	fmt.Printf("  idempotency    %d retries returned the same hold, %d did not\n", replayOK.Load(), replayBad.Load())
	fmt.Printf("  confirmed      %d   left to expire %d\n", confirmed.Load(), expired.Load())

	fmt.Printf("\n▶ waiting %s for unpaid holds to expire…\n", *holdTTL+2*time.Second)
	time.Sleep(*holdTTL + 2*time.Second)
	var st stats
	req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, *url+"/stats", nil)
	if resp, err := client.Do(req); err == nil {
		_ = json.NewDecoder(resp.Body).Decode(&st)
		_ = resp.Body.Close()
	}
	fmt.Printf("  final          total %d = available %d + held %d + sold %d\n", st.Total, st.Available, st.Held, st.Sold)

	checks := []struct {
		name string
		ok   bool
	}{
		{"no oversell (sold ≤ stock)", st.Sold <= *stock && st.Oversold == 0},
		{"every unit accounted for (available+held+sold = total)", st.InvariantOK},
		{"holds granted never exceed stock", held.Load() <= int64(*stock)},
		{"sold = confirmed holds", int64(st.Sold) == confirmed.Load()},
		{"expired holds returned to the pool", st.Held == 0 && int64(st.Available) == int64(*stock)-confirmed.Load()},
		{"idempotent retries", replayBad.Load() == 0},
	}
	failed := false
	for _, c := range checks {
		mark := "✅"
		if !c.ok {
			mark, failed = "❌", true
		}
		fmt.Printf("  %s %s\n", mark, c.name)
	}
	if failed {
		os.Exit(1)
	}
}

func post(c *http.Client, url string, body any, idemKey string) (int, map[string]any) {
	var buf bytes.Buffer
	if body != nil {
		_ = json.NewEncoder(&buf).Encode(body)
	}
	req, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, url, &buf)
	req.Header.Set("Content-Type", "application/json")
	if idemKey != "" {
		req.Header.Set("Idempotency-Key", idemKey)
	}
	resp, err := c.Do(req)
	if err != nil {
		return 0, nil
	}
	defer func() { _ = resp.Body.Close() }()
	out := map[string]any{}
	_ = json.NewDecoder(resp.Body).Decode(&out)
	return resp.StatusCode, out
}
