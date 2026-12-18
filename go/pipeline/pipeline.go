// Package pipeline holds the alert pipeline core: ingestion, fingerprinting,
// deduplication and topology-aware correlation. It depends only on the
// standard library; Kafka, Redis and the graph store sit behind interfaces.
package pipeline

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"
)

// ---------- Common Event Model ----------

type Severity string

const (
	SevCritical Severity = "critical"
	SevMajor    Severity = "major"
	SevMinor    Severity = "minor"
	SevWarning  Severity = "warning"
	SevInfo     Severity = "info"
	SevClear    Severity = "clear"
)

func ValidSeverity(s Severity) bool {
	switch s {
	case SevCritical, SevMajor, SevMinor, SevWarning, SevInfo, SevClear:
		return true
	default:
		return false
	}
}

var severityWeight = map[Severity]float64{
	SevCritical: 1.0, SevMajor: 0.75, SevMinor: 0.5, SevWarning: 0.3, SevInfo: 0.1,
}

// Availability failures are more often causes; latency is more often a symptom.
var classPrior = map[string]float64{
	"availability": 1.0, "saturation": 0.7, "errors": 0.5, "latency": 0.3,
}

type Event struct {
	EventID     string            `json:"event_id"`
	TenantID    string            `json:"tenant_id"`
	SourceSys   string            `json:"source_system"`
	ObservedAt  time.Time         `json:"observed_at"`
	ReceivedAt  time.Time         `json:"received_at"`
	Severity    Severity          `json:"severity"`
	EventClass  string            `json:"event_class"`
	MetricName  string            `json:"metric_name,omitempty"`
	CheckName   string            `json:"check_name"`
	Node        string            `json:"node"`
	CIID        string            `json:"ci_id,omitempty"`
	Summary     string            `json:"summary"`
	Labels      map[string]string `json:"labels,omitempty"`
	Fingerprint string            `json:"fingerprint"`
}

// Fingerprint identifies "the same problem on the same thing". Severity,
// timestamps and free text are excluded so that repeats and escalations
// collapse into one alert. The CI id is preferred over the reported node name
// because two sources often name one host differently.
func Fingerprint(e *Event) string {
	resource := e.CIID
	if resource == "" {
		resource = strings.ToLower(strings.TrimSpace(e.Node))
	}
	h := sha256.New()
	for _, part := range []string{e.TenantID, e.SourceSys, resource, e.CheckName, e.MetricName} {
		h.Write([]byte(part))
		h.Write([]byte{0x1f}) // unit separator: "ab"+"c" must differ from "a"+"bc"
	}
	return hex.EncodeToString(h.Sum(nil)[:16])
}

// ---------- Ports ----------

type Producer interface {
	Produce(ctx context.Context, topic, key string, value []byte) error
}

// TenantResolver maps the verified client identity (mTLS SPIFFE ID or API
// key) to a tenant. The tenant is never read from the request body.
type TenantResolver interface {
	Resolve(r *http.Request) (tenantID string, err error)
}

type CIResolver interface {
	Resolve(ctx context.Context, tenantID, node string, labels map[string]string) (ciID string, ok bool)
}

type MaintenanceChecker interface {
	ActiveWindow(ctx context.Context, tenantID, ciID string, at time.Time) (windowID string, active bool)
}

// Topology answers "what does this CI depend on", nearest first.
// The returned map is dependency CI id -> hop distance (1 = direct).
type Topology interface {
	Dependencies(ctx context.Context, tenantID, ciID string, maxHops int) (map[string]int, error)
}

type ChangeLookup interface {
	RecentChange(ctx context.Context, tenantID, ciID string, since time.Time) bool
}

// ---------- Ingestion gateway ----------

const (
	TopicNormalized = "events.normalized"
	TopicDeduped    = "alerts.deduped"
	TopicCorrelated = "alerts.correlated"
	maxBodyBytes    = 1 << 20
)

type Gateway struct {
	Tenants     TenantResolver
	CIs         CIResolver
	Producer    Producer
	RateLimiter *TenantRateLimiter
	RedactPII   bool
	Now         func() time.Time
}

// ServeHTTP accepts a JSON array of events already mapped to CEM field names
// by a source adapter. It returns 202 only after Kafka has acknowledged every
// record, so a sender that receives an error can safely retry.
func (g *Gateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	tenantID, err := g.Tenants.Resolve(r)
	if err != nil {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	if g.RateLimiter != nil && !g.RateLimiter.Allow(tenantID) {
		w.Header().Set("Retry-After", "1")
		http.Error(w, "rate limit exceeded", http.StatusTooManyRequests)
		return
	}
	var batch []Event
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	if err := dec.Decode(&batch); err != nil {
		http.Error(w, "invalid payload", http.StatusBadRequest)
		return
	}
	if dec.More() {
		http.Error(w, "invalid payload: unexpected trailing data", http.StatusBadRequest)
		return
	}
	if len(batch) == 0 {
		http.Error(w, "empty event batch", http.StatusBadRequest)
		return
	}
	now := g.Now()
	for i := range batch {
		e := &batch[i]
		if e.CheckName == "" || e.Node == "" || e.Severity == "" {
			http.Error(w, fmt.Sprintf("event %d: check_name, node and severity are required", i), http.StatusUnprocessableEntity)
			return
		}
		if !ValidSeverity(e.Severity) {
			http.Error(w, fmt.Sprintf("event %d: invalid severity %q", i, e.Severity), http.StatusUnprocessableEntity)
			return
		}
		if g.RedactPII {
			RedactEvent(e)
		}
		e.TenantID = tenantID // overwrite whatever the client sent
		e.EventID = newID()
		e.ReceivedAt = now
		if e.ObservedAt.IsZero() || e.ObservedAt.After(now.Add(5*time.Minute)) {
			e.ObservedAt = now // reject clock skew from the future
		}
		if g.CIs != nil {
			if ci, ok := g.CIs.Resolve(r.Context(), tenantID, e.Node, e.Labels); ok {
				e.CIID = ci
			}
		}
		e.Fingerprint = Fingerprint(e)
	}
	for i := range batch {
		e := &batch[i]
		payload, err := json.Marshal(e)
		if err != nil {
			http.Error(w, "failed to encode event", http.StatusInternalServerError)
			return
		}
		// Keyed by tenant + fingerprint: every repeat of one alert lands on one
		// partition, in order, and so on one dedup worker.
		if err := g.Producer.Produce(r.Context(), TopicNormalized, e.TenantID+"|"+e.Fingerprint, payload); err != nil {
			http.Error(w, "temporarily unavailable", http.StatusServiceUnavailable)
			return
		}
	}
	w.WriteHeader(http.StatusAccepted)
}

func newID() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// ---------- Deduplication ----------

type AlertState string

const (
	StateOpen       AlertState = "open"
	StateSuppressed AlertState = "suppressed"
	StateResolved   AlertState = "resolved"
)

type Alert struct {
	AlertID      string     `json:"alert_id"`
	TenantID     string     `json:"tenant_id"`
	Fingerprint  string     `json:"fingerprint"`
	CIID         string     `json:"ci_id"`
	Node         string     `json:"node,omitempty"`
	CheckName    string     `json:"check_name"`
	EventClass   string     `json:"event_class"`
	Severity     Severity   `json:"severity"`
	State        AlertState `json:"state"`
	FirstSeen    time.Time  `json:"first_seen_at"`
	LastSeen     time.Time  `json:"last_seen_at"`
	EventCount   int64      `json:"event_count"`
	Flapping     bool       `json:"flapping,omitempty"`
	FlapCount    int        `json:"flap_count,omitempty"`
	SuppressedBy string     `json:"suppressed_by,omitempty"`
	Summary      string     `json:"summary"`
}

// DedupStore holds one record per open fingerprint. In production this is
// Redis (HSET with a TTL); Kafka key ordering gives a single writer per key.
type DedupStore interface {
	Get(ctx context.Context, tenantID, fingerprint string) (*Alert, bool, error)
	Put(ctx context.Context, a *Alert, ttl time.Duration) error
	Delete(ctx context.Context, tenantID, fingerprint string) error
}

type Deduper struct {
	Store         DedupStore
	Maintenance   MaintenanceChecker
	Producer      Producer
	// StaleAfter expires an alert whose source stopped sending without a clear.
	StaleAfter    time.Duration
	FlapThreshold int
}

// Handle processes one normalized event. It emits downstream only when the
// alert is new, changes severity, leaves suppression or resolves; every other
// repeat just increments a counter. That is where most noise reduction happens.
func (d *Deduper) Handle(ctx context.Context, e *Event) (emitted bool, err error) {
	cur, found, err := d.Store.Get(ctx, e.TenantID, e.Fingerprint)
	if err != nil {
		return false, err
	}

	if e.Severity == SevClear {
		if !found {
			return false, nil // clear for something we never opened
		}
		cur.State, cur.LastSeen = StateResolved, e.ObservedAt
		if err := d.Store.Delete(ctx, e.TenantID, e.Fingerprint); err != nil {
			return false, err
		}
		return true, d.emit(ctx, cur)
	}

	windowID, inMaintenance := "", false
	if e.CIID != "" && d.Maintenance != nil {
		windowID, inMaintenance = d.Maintenance.ActiveWindow(ctx, e.TenantID, e.CIID, e.ObservedAt)
	}
	state := StateOpen
	if inMaintenance {
		state = StateSuppressed
	}

	if !found {
		a := &Alert{
			AlertID: newID(), TenantID: e.TenantID, Fingerprint: e.Fingerprint, CIID: e.CIID, Node: e.Node,
			CheckName: e.CheckName, EventClass: e.EventClass, Severity: e.Severity, State: state,
			FirstSeen: e.ObservedAt, LastSeen: e.ObservedAt, EventCount: 1,
			SuppressedBy: windowID, Summary: e.Summary,
		}
		if err := d.Store.Put(ctx, a, d.StaleAfter); err != nil {
			return false, err
		}
		return true, d.emit(ctx, a)
	}

	changed := cur.Severity != e.Severity || cur.State != state
	if changed {
		cur.FlapCount++
		if d.FlapThreshold > 0 && cur.FlapCount >= d.FlapThreshold {
			cur.Flapping = true
		}
	}
	if cur.Node == "" {
		cur.Node = e.Node
	}
	cur.EventCount++
	if e.ObservedAt.After(cur.LastSeen) {
		cur.LastSeen = e.ObservedAt
	}
	cur.Severity, cur.State, cur.SuppressedBy = e.Severity, state, windowID
	if err := d.Store.Put(ctx, cur, d.StaleAfter); err != nil {
		return false, err
	}
	if !changed {
		return false, nil
	}
	return true, d.emit(ctx, cur)
}

func (d *Deduper) emit(ctx context.Context, a *Alert) error {
	payload, _ := json.Marshal(a)
	// Keyed by tenant so one correlation worker sees a tenant's whole storm.
	return d.Producer.Produce(ctx, TopicDeduped, a.TenantID, payload)
}

// ---------- Correlation and root cause scoring ----------

type CorrelatorConfig struct {
	Window      time.Duration // an alert joins a group active within this window
	MaxGroupAge time.Duration // maximum lifetime of an open group before auto-close
	MaxHops     int           // dependency distance that still counts as related
	MaxGroup    int           // safety cap on group size
	ChangeLook  time.Duration // how far back a change counts as a suspect
	// Feature weights; they must sum to 1.
	WCoverage, WEarliness, WSeverity, WClass, WChange float64
}

func DefaultCorrelatorConfig() CorrelatorConfig {
	return CorrelatorConfig{
		Window: 5 * time.Minute, MaxGroupAge: 24 * time.Hour, MaxHops: 3, MaxGroup: 2000, ChangeLook: time.Hour,
		WCoverage: 0.40, WEarliness: 0.25, WSeverity: 0.15, WClass: 0.10, WChange: 0.10,
	}
}

type RCACandidate struct {
	CIID       string             `json:"ci_id"`
	Score      float64            `json:"score"`
	Features   map[string]float64 `json:"features"`
	AlertCount int                `json:"alert_count"`
}

type Group struct {
	GroupID      string            `json:"group_id"`
	TenantID     string            `json:"tenant_id"`
	Status       string            `json:"status"`
	OpenedAt     time.Time         `json:"opened_at"`
	LastActivity time.Time         `json:"last_activity_at"`
	Alerts       map[string]*Alert `json:"alerts"` // by fingerprint
	RawEvents    int64             `json:"raw_event_count"`
	RootCause      *RCACandidate     `json:"root_cause,omitempty"`
	Candidates     []RCACandidate    `json:"rca_candidates"`
	MergedGroupIDs []string          `json:"merged_group_ids,omitempty"`

	// deps caches each member CI's dependency closure for the group's lifetime.
	deps map[string]map[string]int
}

type Correlator struct {
	Cfg      CorrelatorConfig
	Topo     Topology
	Changes  ChangeLookup
	Producer Producer

	mu            sync.Mutex
	groups        map[string][]*Group // tenant -> open groups
	tenantWeights map[string]CorrelatorConfig
}

func NewCorrelator(cfg CorrelatorConfig, t Topology, c ChangeLookup, p Producer) *Correlator {
	return &Correlator{
		Cfg:           cfg,
		Topo:          t,
		Changes:       c,
		Producer:      p,
		groups:        map[string][]*Group{},
		tenantWeights: map[string]CorrelatorConfig{},
	}
}

// Handle places one deduplicated alert into a correlation group, rescores the
// group's root cause and publishes the updated group.
func (c *Correlator) Handle(ctx context.Context, a *Alert) (*Group, error) {
	if a.State == StateSuppressed {
		return nil, nil // maintenance: recorded upstream, never correlated or paged
	}
	if a.CIID == "" {
		return nil, errors.New("alert has no CI binding; route to the unbound queue")
	}
	c.mu.Lock()
	defer c.mu.Unlock()

	if a.State == StateResolved {
		return c.resolve(ctx, a)
	}

	deps, err := c.Topo.Dependencies(ctx, a.TenantID, a.CIID, c.Cfg.MaxHops)
	if err != nil {
		return nil, fmt.Errorf("topology lookup: %w", err)
	}

	// 1. Find every open group this alert is related to, in time and topology.
	var matches []*Group
	for _, g := range c.groups[a.TenantID] {
		if a.LastSeen.Sub(g.LastActivity) > c.Cfg.Window || len(g.Alerts) >= c.Cfg.MaxGroup {
			continue
		}
		if c.related(g, a.CIID, deps) {
			matches = append(matches, g)
		}
	}

	// 2. Join, merge or open.
	var g *Group
	switch len(matches) {
	case 0:
		g = &Group{GroupID: newID(), TenantID: a.TenantID, Status: "open", OpenedAt: a.FirstSeen,
			Alerts: map[string]*Alert{}, deps: map[string]map[string]int{}}
		c.groups[a.TenantID] = append(c.groups[a.TenantID], g)
	default:
		// The alert bridges several groups: fold them into the oldest.
		sort.Slice(matches, func(i, j int) bool { return matches[i].OpenedAt.Before(matches[j].OpenedAt) })
		g = matches[0]
		for _, other := range matches[1:] {
			c.merge(g, other)
		}
	}
	if prev, ok := g.Alerts[a.Fingerprint]; ok {
		g.RawEvents -= prev.EventCount
	}
	g.Alerts[a.Fingerprint] = a
	g.RawEvents += a.EventCount
	g.deps[a.CIID] = deps
	if a.FirstSeen.Before(g.OpenedAt) {
		g.OpenedAt = a.FirstSeen
	}
	if a.LastSeen.After(g.LastActivity) {
		g.LastActivity = a.LastSeen
	}

	// 3. Rescore and publish.
	c.score(ctx, g)
	return g, c.publish(ctx, g)
}

// related reports whether ci belongs with group g: it is the same CI as a
// member, one is within MaxHops of the other along dependency edges, or both
// depend directly on a shared CI (siblings behind one database or switch).
func (c *Correlator) related(g *Group, ci string, deps map[string]int) bool {
	for member, memberDeps := range g.deps {
		if member == ci {
			return true
		}
		if _, ok := deps[member]; ok { // ci depends on member
			return true
		}
		if _, ok := memberDeps[ci]; ok { // member depends on ci
			return true
		}
		for d, hop := range deps {
			if hop == 1 && memberDeps[d] == 1 {
				return true
			}
		}
	}
	return false
}

func (c *Correlator) merge(dst, src *Group) {
	for fp, a := range src.Alerts {
		dst.Alerts[fp] = a
	}
	for ci, d := range src.deps {
		dst.deps[ci] = d
	}
	dst.RawEvents += src.RawEvents
	if src.OpenedAt.Before(dst.OpenedAt) {
		dst.OpenedAt = src.OpenedAt
	}
	if src.LastActivity.After(dst.LastActivity) {
		dst.LastActivity = src.LastActivity
	}
	src.Status = "merged"
	dst.MergedGroupIDs = append(dst.MergedGroupIDs, src.GroupID)
	dst.MergedGroupIDs = append(dst.MergedGroupIDs, src.MergedGroupIDs...)
	open := c.groups[dst.TenantID][:0]
	for _, g := range c.groups[dst.TenantID] {
		if g != src {
			open = append(open, g)
		}
	}
	c.groups[dst.TenantID] = open
}

// score ranks every alerting CI in the group as a root cause candidate.
//
//	coverage  share of the other alerting CIs that depend on the candidate
//	earliness how close the candidate's first alert is to the start of the storm
//	severity  worst severity on the candidate
//	class     prior by event class (availability > saturation > errors > latency)
//	change    1 if a change was recorded on the candidate shortly before
func (c *Correlator) score(ctx context.Context, g *Group) {
	type agg struct {
		first time.Time
		sev   float64
		class float64
		n     int
	}
	byCI := map[string]*agg{}
	for _, a := range g.Alerts {
		x := byCI[a.CIID]
		if x == nil {
			x = &agg{first: a.FirstSeen}
			byCI[a.CIID] = x
		}
		if a.FirstSeen.Before(x.first) {
			x.first = a.FirstSeen
		}
		x.sev = max(x.sev, severityWeight[a.Severity])
		x.class = max(x.class, classPrior[a.EventClass])
		x.n++
	}

	span := g.LastActivity.Sub(g.OpenedAt)
	if span < time.Second {
		span = time.Second
	}
	cfg := c.Cfg
	if tw, ok := c.tenantWeights[g.TenantID]; ok {
		cfg = tw
	}
	out := make([]RCACandidate, 0, len(byCI))
	for ci, x := range byCI {
		dependents := 0
		for other := range byCI {
			if other == ci {
				continue
			}
			if _, ok := g.deps[other][ci]; ok {
				dependents++
			}
		}
		coverage := 1.0 // a lone CI explains itself
		if len(byCI) > 1 {
			coverage = float64(dependents) / float64(len(byCI)-1)
		}
		earliness := 1 - float64(x.first.Sub(g.OpenedAt))/float64(span)
		if earliness < 0 {
			earliness = 0
		} else if earliness > 1 {
			earliness = 1
		}
		change := 0.0
		if c.Changes != nil && c.Changes.RecentChange(ctx, g.TenantID, ci, g.OpenedAt.Add(-cfg.ChangeLook)) {
			change = 1
		}
		f := map[string]float64{"coverage": coverage, "earliness": earliness,
			"severity": x.sev, "class": x.class, "change": change}
		s := cfg.WCoverage*coverage + cfg.WEarliness*earliness +
			cfg.WSeverity*x.sev + cfg.WClass*x.class + cfg.WChange*change
		out = append(out, RCACandidate{CIID: ci, Score: round3(s), Features: f, AlertCount: x.n})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Score != out[j].Score {
			return out[i].Score > out[j].Score
		}
		return out[i].CIID < out[j].CIID // deterministic tie-break
	})
	if len(out) > 3 {
		out = out[:3]
	}
	g.Candidates = out
	g.RootCause = &out[0]
}

func (c *Correlator) resolve(ctx context.Context, a *Alert) (*Group, error) {
	for _, g := range c.groups[a.TenantID] {
		if _, ok := g.Alerts[a.Fingerprint]; !ok {
			continue
		}
		g.Alerts[a.Fingerprint] = a
		if a.LastSeen.After(g.LastActivity) {
			g.LastActivity = a.LastSeen
		}
		for _, m := range g.Alerts {
			if m.State != StateResolved {
				return g, c.publish(ctx, g) // still active members
			}
		}
		// Every member cleared: close the group and drop it from memory.
		g.Status = "resolved"
		open := c.groups[a.TenantID][:0]
		for _, x := range c.groups[a.TenantID] {
			if x != g {
				open = append(open, x)
			}
		}
		c.groups[a.TenantID] = open
		return g, c.publish(ctx, g)
	}
	return nil, nil
}

func (c *Correlator) publish(ctx context.Context, g *Group) error {
	payload, _ := json.Marshal(g)
	return c.Producer.Produce(ctx, TopicCorrelated, g.TenantID+"|"+g.GroupID, payload)
}

// ExpireStale closes open groups that exceeded MaxGroupAge or inactivity TTL,
// publishing their final resolved state.
func (c *Correlator) ExpireStale(ctx context.Context, now time.Time, idleAfter time.Duration) ([]*Group, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	var closed []*Group
	for tenant, list := range c.groups {
		kept := list[:0]
		for _, g := range list {
			ageExceeded := c.Cfg.MaxGroupAge > 0 && now.Sub(g.OpenedAt) >= c.Cfg.MaxGroupAge
			idleExceeded := idleAfter > 0 && now.Sub(g.LastActivity) >= idleAfter
			if ageExceeded || idleExceeded {
				g.Status = "resolved"
				closed = append(closed, g)
				continue
			}
			kept = append(kept, g)
		}
		c.groups[tenant] = kept
	}
	for _, g := range closed {
		if err := c.publish(ctx, g); err != nil {
			return closed, err
		}
	}
	return closed, nil
}

// TuneWeights adjusts a tenant's RCA feature weights based on SRE feedback.
func (c *Correlator) TuneWeights(tenantID string, accurate bool, predictedFeatures, actualFeatures map[string]float64) {
	if accurate || len(actualFeatures) == 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	cfg, ok := c.tenantWeights[tenantID]
	if !ok {
		cfg = c.Cfg
	}
	step := 0.02
	bump := func(name string, w *float64) {
		if actualFeatures[name] > predictedFeatures[name] {
			*w += step
		}
	}
	bump("coverage", &cfg.WCoverage)
	bump("earliness", &cfg.WEarliness)
	bump("severity", &cfg.WSeverity)
	bump("class", &cfg.WClass)
	bump("change", &cfg.WChange)
	sum := cfg.WCoverage + cfg.WEarliness + cfg.WSeverity + cfg.WClass + cfg.WChange
	if sum > 0 {
		cfg.WCoverage /= sum
		cfg.WEarliness /= sum
		cfg.WSeverity /= sum
		cfg.WClass /= sum
		cfg.WChange /= sum
	}
	c.tenantWeights[tenantID] = cfg
}

func round3(f float64) float64 { return float64(int(f*1000+0.5)) / 1000 }
