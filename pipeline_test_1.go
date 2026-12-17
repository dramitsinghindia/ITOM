package pipeline

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

type memProducer struct{ msgs map[string][][]byte }

func (m *memProducer) Produce(_ context.Context, topic, _ string, v []byte) error {
	if m.msgs == nil {
		m.msgs = map[string][][]byte{}
	}
	m.msgs[topic] = append(m.msgs[topic], v)
	return nil
}

type memStore map[string]*Alert

func (s memStore) Get(_ context.Context, t, fp string) (*Alert, bool, error) {
	a, ok := s[t+fp]
	if !ok {
		return nil, false, nil
	}
	cp := *a
	return &cp, true, nil
}
func (s memStore) Put(_ context.Context, a *Alert, _ time.Duration) error {
	s[a.TenantID+a.Fingerprint] = a
	return nil
}
func (s memStore) Delete(_ context.Context, t, fp string) error { delete(s, t+fp); return nil }

type fixedTenant string

func (f fixedTenant) Resolve(*http.Request) (string, error) { return string(f), nil }

type ciByNode map[string]string

func (c ciByNode) Resolve(_ context.Context, _, node string, _ map[string]string) (string, bool) {
	id, ok := c[node]
	return id, ok
}

// edges: ci -> direct dependencies
type memTopo map[string][]string

func (m memTopo) Dependencies(_ context.Context, _, ci string, maxHops int) (map[string]int, error) {
	out := map[string]int{}
	frontier := []string{ci}
	for hop := 1; hop <= maxHops; hop++ {
		var next []string
		for _, n := range frontier {
			for _, d := range m[n] {
				if _, seen := out[d]; !seen && d != ci {
					out[d] = hop
					next = append(next, d)
				}
			}
		}
		frontier = next
	}
	return out, nil
}

type window struct{ ci string }

func (w window) ActiveWindow(_ context.Context, _, ci string, _ time.Time) (string, bool) {
	return "mw-1", ci == w.ci
}

var t0 = time.Date(2026, 11, 17, 10, 0, 0, 0, time.UTC)

func TestGatewayOverridesTenantAndFingerprints(t *testing.T) {
	p := &memProducer{}
	g := &Gateway{Tenants: fixedTenant("t1"), CIs: ciByNode{"db01": "ci-db"}, Producer: p, Now: func() time.Time { return t0 }}
	body, _ := json.Marshal([]Event{{TenantID: "evil", SourceSys: "prometheus", Severity: SevCritical, CheckName: "Down", Node: "db01"}})
	rec := httptest.NewRecorder()
	g.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/events", bytes.NewReader(body)))
	if rec.Code != http.StatusAccepted {
		t.Fatalf("status %d", rec.Code)
	}
	var e Event
	json.Unmarshal(p.msgs[TopicNormalized][0], &e)
	if e.TenantID != "t1" || e.CIID != "ci-db" || e.Fingerprint == "" {
		t.Fatalf("bad event: %+v", e)
	}
}

func TestFingerprintIgnoresSeverityAndText(t *testing.T) {
	a := &Event{TenantID: "t1", SourceSys: "zabbix", Node: "Web01 ", CheckName: "HighCPU", Severity: SevWarning, Summary: "cpu 91%"}
	b := &Event{TenantID: "t1", SourceSys: "zabbix", Node: "web01", CheckName: "HighCPU", Severity: SevCritical, Summary: "cpu 99%"}
	c := &Event{TenantID: "t2", SourceSys: "zabbix", Node: "web01", CheckName: "HighCPU"}
	if Fingerprint(a) != Fingerprint(b) {
		t.Fatal("same problem must share a fingerprint")
	}
	if Fingerprint(a) == Fingerprint(c) {
		t.Fatal("tenants must not share fingerprints")
	}
}

func TestDedupCollapsesRepeats(t *testing.T) {
	p := &memProducer{}
	d := &Deduper{Store: memStore{}, Producer: p, StaleAfter: time.Hour}
	ctx := context.Background()
	ev := func(sev Severity, at time.Duration) *Event {
		e := &Event{TenantID: "t1", SourceSys: "prometheus", CIID: "ci-web", Node: "web", CheckName: "HighCPU", Severity: sev, ObservedAt: t0.Add(at)}
		e.Fingerprint = Fingerprint(e)
		return e
	}
	emits := 0
	for i := 0; i < 100; i++ {
		if ok, _ := d.Handle(ctx, ev(SevWarning, time.Duration(i)*time.Second)); ok {
			emits++
		}
	}
	if ok, _ := d.Handle(ctx, ev(SevCritical, 101*time.Second)); ok { // escalation
		emits++
	}
	if ok, _ := d.Handle(ctx, ev(SevClear, 102*time.Second)); ok { // resolve
		emits++
	}
	if emits != 3 {
		t.Fatalf("want 3 emits for 102 events, got %d", emits)
	}
	var last Alert
	json.Unmarshal(p.msgs[TopicDeduped][2], &last)
	if last.State != StateResolved || last.EventCount != 101 {
		t.Fatalf("bad final alert: %+v", last)
	}
}

func TestMaintenanceSuppresses(t *testing.T) {
	p := &memProducer{}
	d := &Deduper{Store: memStore{}, Producer: p, Maintenance: window{ci: "ci-db"}, StaleAfter: time.Hour}
	e := &Event{TenantID: "t1", CIID: "ci-db", Node: "db", CheckName: "Down", Severity: SevCritical, ObservedAt: t0}
	e.Fingerprint = Fingerprint(e)
	d.Handle(context.Background(), e)
	var a Alert
	json.Unmarshal(p.msgs[TopicDeduped][0], &a)
	if a.State != StateSuppressed || a.SuppressedBy != "mw-1" {
		t.Fatalf("want suppressed, got %+v", a)
	}
	c := NewCorrelator(DefaultCorrelatorConfig(), memTopo{}, nil, p)
	if g, _ := c.Handle(context.Background(), &a); g != nil {
		t.Fatal("suppressed alerts must not be correlated")
	}
}

// Storm: the database fails; three apps that depend on it, the service above
// them and an unrelated host all alert. Expect one group of 5 with the
// database as root cause, and a separate group for the unrelated host.
func TestCorrelationFindsRootCause(t *testing.T) {
	topo := memTopo{
		"svc-checkout": {"app-cart", "app-pay", "app-catalog"},
		"app-cart":     {"db-orders"},
		"app-pay":      {"db-orders"},
		"app-catalog":  {"db-orders"},
		"db-orders":    {"host-db1"},
	}
	p := &memProducer{}
	c := NewCorrelator(DefaultCorrelatorConfig(), topo, nil, p)
	ctx := context.Background()
	mk := func(ci, class string, sev Severity, at time.Duration) *Alert {
		return &Alert{AlertID: ci, TenantID: "t1", Fingerprint: "fp-" + ci, CIID: ci, EventClass: class,
			Severity: sev, State: StateOpen, FirstSeen: t0.Add(at), LastSeen: t0.Add(at), EventCount: 40}
	}
	var g *Group
	// Symptoms arrive before the cause's own alert, as they often do.
	for _, a := range []*Alert{
		mk("app-cart", "latency", SevMajor, 5*time.Second),
		mk("db-orders", "availability", SevCritical, 0),
		mk("app-pay", "errors", SevMajor, 8*time.Second),
		mk("svc-checkout", "errors", SevCritical, 20*time.Second),
		mk("app-catalog", "latency", SevMinor, 25*time.Second),
	} {
		var err error
		if g, err = c.Handle(ctx, a); err != nil {
			t.Fatal(err)
		}
	}
	other, _ := c.Handle(ctx, mk("host-batch9", "saturation", SevWarning, 30*time.Second))

	if len(c.groups["t1"]) != 2 || other.GroupID == g.GroupID {
		t.Fatalf("want 2 groups, got %d", len(c.groups["t1"]))
	}
	if len(g.Alerts) != 5 || g.RawEvents != 200 {
		t.Fatalf("group has %d alerts, %d raw events", len(g.Alerts), g.RawEvents)
	}
	if g.RootCause.CIID != "db-orders" {
		t.Fatalf("root cause = %s (%v)", g.RootCause.CIID, g.Candidates)
	}
	t.Logf("root cause %s score %.3f features %v", g.RootCause.CIID, g.RootCause.Score, g.RootCause.Features)
	t.Logf("compression: %d raw events -> 1 correlated alert", g.RawEvents)
}

func TestBridgingAlertMergesGroups(t *testing.T) {
	topo := memTopo{"a": {"b"}, "b": {"c"}, "c": {"d"}, "d": {"e"}, "e": {"f"}}
	cfg := DefaultCorrelatorConfig()
	cfg.MaxHops = 2
	c := NewCorrelator(cfg, topo, nil, &memProducer{})
	ctx := context.Background()
	mk := func(ci string) *Alert {
		return &Alert{TenantID: "t1", Fingerprint: ci, CIID: ci, Severity: SevMajor, State: StateOpen, FirstSeen: t0, LastSeen: t0, EventCount: 1}
	}
	c.Handle(ctx, mk("a"))
	c.Handle(ctx, mk("e")) // 4 hops from a: separate group
	if len(c.groups["t1"]) != 2 {
		t.Fatalf("want 2 groups before bridge, got %d", len(c.groups["t1"]))
	}
	g, _ := c.Handle(ctx, mk("c")) // within 2 hops of both
	if len(c.groups["t1"]) != 1 || len(g.Alerts) != 3 {
		t.Fatalf("bridge should merge: groups=%d alerts=%d", len(c.groups["t1"]), len(g.Alerts))
	}
}
