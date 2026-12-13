package admin

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"

	"ticketing/internal/inventory"
	"ticketing/internal/orders"
	"ticketing/internal/payments"
	"ticketing/internal/platform/kafka"
	"ticketing/internal/platform/postgres"
	"ticketing/internal/platform/telemetry"
	"ticketing/internal/platform/testkit"
)

func TestMain(m *testing.M) { os.Exit(testkit.RunWithPostgres(m)) }

func TestAdmin(t *testing.T) {
	ctx := context.Background()
	pg, err := postgres.Connect(ctx, testkit.PostgresURL(), 2, orders.Schema...)
	if err != nil {
		t.Fatal(err)
	}
	defer pg.Close()
	mr, rdb := testkit.Redis(t)
	inv := inventory.NewStore(rdb, "item", time.Minute, 2)
	brokers := testkit.Kafka(t)
	kc, err := kafka.NewClient(ctx, brokers, orders.Topics(1))
	if err != nil {
		t.Fatal(err)
	}
	defer kc.Close()
	resets := 0
	a := New(inv, orders.NewRepo(pg), rdb, kc, Config{Brokers: brokers, QueueSeqKey: "q", AdmitRate: 10, InitialStock: 7,
		OnReset: func() { resets++ }}, telemetry.NewJourney("test"))
	mux := http.NewServeMux()
	mux.HandleFunc("GET /stats", a.Stats)
	mux.HandleFunc("POST /reset", a.Reset)
	mux.HandleFunc("POST /chaos", a.Chaos)
	mux.HandleFunc("POST /poison", a.Poison)
	mux.HandleFunc("GET /dlq", a.ListDLQ)
	mux.HandleFunc("POST /redrive", a.Redrive)
	mux.HandleFunc("POST /pause-redis", a.PauseRedis)
	do := func(method, target, body string) (int, map[string]any) {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(method, target, strings.NewReader(body)))
		out := map[string]any{}
		_ = json.Unmarshal(rec.Body.Bytes(), &out)
		return rec.Code, out
	}
	if code, _ := do("POST", "/reset", ""); code != 200 || resets != 1 {
		t.Fatalf("reset %d", code)
	}
	code, st := do("GET", "/stats", "")
	if code != 200 || st["invariant_ok"] != true || st["oversold_units"].(float64) != 0 || st["inventory"].(map[string]any)["total"].(float64) != 7 {
		t.Fatalf("stats %d %v", code, st)
	}
	if code, _ := do("POST", "/chaos", `{"timeout_before_charge_rate":0.5,"timeout_after_charge_rate":0.1,"latency_ms":9}`); code != 200 ||
		mr.HGet(payments.ChaosKey, "latency_ms") != "9" || mr.HGet(payments.ChaosKey, "timeout_after_charge_rate") != "0.1" {
		t.Fatal("chaos")
	}
	if code, _ := do("POST", "/chaos", `{"timeout_before_charge_rate":0.7,"timeout_after_charge_rate":0.7,"latency_ms":9}`); code != 400 {
		t.Fatal("rates over 1 must be refused")
	}
	for _, tt := range []struct {
		body string
		want int
	}{{`{"topic":"nope"}`, 400}, {`{"topic":"checkout.commands"}`, 202}, {`{"topic":"payment.events"}`, 202}} {
		if code, _ := do("POST", "/poison", tt.body); code != tt.want {
			t.Fatalf("poison %s: %d", tt.body, code)
		}
	}
	// Empty: a JSON list, never null (the emulator page reads .length).
	if code, empty := do("GET", "/dlq", ""); code != 200 || empty["messages"] == nil {
		t.Fatalf("empty dlq %d %v", code, empty)
	}
	// Park a message on the dead-letter topic as a worker would.
	if err := kc.ProduceSync(ctx, &kgo.Record{Topic: orders.CheckoutDLQ, Key: []byte("o1"), Value: []byte("{}"),
		Headers: []kgo.RecordHeader{{Key: "source_topic", Value: []byte(orders.CheckoutTopic)}, {Key: "error", Value: []byte("bad")}}}).FirstErr(); err != nil {
		t.Fatal(err)
	}
	code, list := do("GET", "/dlq", "")
	if code != 200 || list["total"].(float64) != 1 {
		t.Fatalf("dlq %d %v", code, list)
	}
	if code, _ := do("POST", "/redrive", `{"topic":"x"}`); code != 400 {
		t.Fatal("redrive bad topic")
	}
	code, rd := do("POST", "/redrive", `{"topic":"checkout.dlq","partition":0,"offset":0}`)
	if code != 200 || rd["redriven"].(float64) != 1 {
		t.Fatalf("redrive %d %v", code, rd)
	}
	if code, rd := do("POST", "/redrive", `{"topic":"payment.dlq"}`); code != 200 || rd["redriven"].(float64) != 0 {
		t.Fatalf("empty dlq redrive %d", code)
	}
	if code, _ := do("POST", "/pause-redis", `{"seconds":0}`); code != 400 {
		t.Fatal("pause bounds")
	}
	if code, _ := do("POST", "/reset?stock=3", ""); code != 200 {
		t.Fatal("reset with stock")
	}
	pg.Close()
	if code, _ := do("POST", "/reset", ""); code != 500 {
		t.Fatal("reset with database down")
	}
	mr.Close()
	if code, _ := do("POST", "/pause-redis", `{"seconds":1}`); code != 503 {
		t.Fatal("pause with Redis down")
	}
	if code, _ := do("GET", "/stats", ""); code != 503 {
		t.Fatal("stats with Redis down")
	}
	kc.Close()
	if code, _ := do("GET", "/dlq", ""); code != 503 {
		t.Fatal("dlq with Kafka client closed")
	}
	if code, _ := do("POST", "/redrive", `{"topic":"checkout.dlq"}`); code != 503 {
		t.Fatal("redrive with Kafka client closed")
	}
	if code, _ := do("POST", "/poison", `{"topic":"checkout.commands"}`); code != 503 {
		t.Fatal("poison with Kafka client closed")
	}
}

func TestResetFailsClosedWhenAStoreIsDown(t *testing.T) {
	ctx := context.Background()
	for _, tt := range []struct {
		name string
		down func(pg *pgxpool.Pool, mr *miniredis.Miniredis)
	}{
		{"PostgreSQL down", func(pg *pgxpool.Pool, _ *miniredis.Miniredis) { pg.Close() }},
		{"Redis down", func(_ *pgxpool.Pool, mr *miniredis.Miniredis) { mr.Close() }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			pg, err := postgres.Connect(ctx, testkit.PostgresURL(), 2, orders.Schema...)
			if err != nil {
				t.Fatal(err)
			}
			defer pg.Close()
			mr, rdb := testkit.Redis(t)
			resets := 0
			a := New(inventory.NewStore(rdb, "item", time.Minute, 2), orders.NewRepo(pg), rdb, nil,
				Config{InitialStock: 7, OnReset: func() { resets++ }}, telemetry.NewJourney("test"))
			tt.down(pg, mr)
			rec := httptest.NewRecorder()
			a.Reset(rec, httptest.NewRequest("POST", "/reset", nil))
			if rec.Code != 500 || resets != 0 {
				t.Fatalf("code %d, resets %d: a failed reset must say so and not report success", rec.Code, resets)
			}
		})
	}
}
