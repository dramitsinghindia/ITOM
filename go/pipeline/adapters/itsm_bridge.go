package adapters

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"itom/go/pipeline"
)

// ITSMTicketRef captures the ITSM ticket created for an ITOM correlation group.
type ITSMTicketRef struct {
	TicketID string    `json:"ticket_id"`
	Number   string    `json:"number"`
	Status   string    `json:"status"`
	Version  int       `json:"version"`
	SyncedAt time.Time `json:"synced_at"`
}

// ITSMBridge bi-directionally synchronizes ITOM correlation groups with an
// external ITSM system (auto-creating Incidents on group correlation and
// auto-resolving them when ITOM clears the group).
type ITSMBridge struct {
	BaseURL  string
	Email    string
	Password string
	Token    string
	MinScore float64
	Client   *http.Client

	mu      sync.Mutex
	token   string
	tickets map[string]ITSMTicketRef // group_id -> ticket ref
}

func NewITSMBridge(baseURL, email, password, staticToken string, minScore float64, timeout time.Duration) *ITSMBridge {
	if minScore <= 0 {
		minScore = 0.4
	}
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	return &ITSMBridge{
		BaseURL:  strings.TrimRight(strings.TrimSpace(baseURL), "/"),
		Email:    strings.TrimSpace(email),
		Password: password,
		Token:    strings.TrimSpace(staticToken),
		MinScore: minScore,
		Client:   &http.Client{Timeout: timeout},
		token:    strings.TrimSpace(staticToken),
		tickets:  map[string]ITSMTicketRef{},
	}
}

// TicketForGroup returns the linked ITSM ticket reference if one was created.
func (b *ITSMBridge) TicketForGroup(groupID string) (ITSMTicketRef, bool) {
	if b == nil {
		return ITSMTicketRef{}, false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	ref, ok := b.tickets[groupID]
	return ref, ok
}

// HandleGroup synchronizes an ITOM group lifecycle event with ITSM.
// Safe to invoke asynchronously from pipeline hooks.
func (b *ITSMBridge) HandleGroup(ctx context.Context, g *pipeline.Group) error {
	if b == nil || b.BaseURL == "" || g == nil || g.GroupID == "" {
		return nil
	}

	b.mu.Lock()
	existing, hasTicket := b.tickets[g.GroupID]
	b.mu.Unlock()

	if g.Status == "resolved" {
		if !hasTicket || existing.Status == "resolved" {
			return nil
		}
		return b.resolveIncident(ctx, g, existing)
	}

	if hasTicket || g.RootCause == nil || g.RootCause.Score < b.MinScore {
		return nil
	}
	return b.createIncident(ctx, g)
}

func (b *ITSMBridge) authToken(ctx context.Context) (string, error) {
	b.mu.Lock()
	tok := b.token
	b.mu.Unlock()
	if tok != "" {
		return tok, nil
	}
	if b.Email == "" || b.Password == "" {
		return "", fmt.Errorf("itsm bridge missing token or login credentials")
	}
	payload, _ := json.Marshal(map[string]string{
		"email":    b.Email,
		"password": b.Password,
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, b.BaseURL+"/api/auth/login", bytes.NewReader(payload))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := b.Client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", fmt.Errorf("itsm login returned HTTP %d", resp.StatusCode)
	}
	var out struct {
		AccessToken string `json:"accessToken"`
		Token       string `json:"token"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return "", err
	}
	tok = out.AccessToken
	if tok == "" {
		tok = out.Token
	}
	if tok == "" {
		return "", fmt.Errorf("itsm login response missing accessToken")
	}
	b.mu.Lock()
	b.token = tok
	b.mu.Unlock()
	return tok, nil
}

func (b *ITSMBridge) doAuthedJSON(ctx context.Context, method, path string, body interface{}, dest interface{}) (int, error) {
	tok, err := b.authToken(ctx)
	if err != nil {
		return 0, err
	}
	var raw []byte
	if body != nil {
		raw, err = json.Marshal(body)
		if err != nil {
			return 0, err
		}
	}
	for attempt := 0; attempt < 2; attempt++ {
		var rdr *bytes.Reader
		if raw != nil {
			rdr = bytes.NewReader(raw)
		} else {
			rdr = bytes.NewReader(nil)
		}
		req, err := http.NewRequestWithContext(ctx, method, b.BaseURL+path, rdr)
		if err != nil {
			return 0, err
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+tok)
		resp, err := b.Client.Do(req)
		if err != nil {
			return 0, err
		}
		if resp.StatusCode == http.StatusUnauthorized && attempt == 0 && b.Token == "" {
			resp.Body.Close()
			b.mu.Lock()
			b.token = ""
			b.mu.Unlock()
			tok, err = b.authToken(ctx)
			if err != nil {
				return http.StatusUnauthorized, err
			}
			continue
		}
		defer resp.Body.Close()
		if dest != nil && resp.StatusCode >= 200 && resp.StatusCode < 300 {
			if err := json.NewDecoder(resp.Body).Decode(dest); err != nil {
				return resp.StatusCode, err
			}
		}
		return resp.StatusCode, nil
	}
	return 0, fmt.Errorf("itsm request exhausted retries")
}

func (b *ITSMBridge) createIncident(ctx context.Context, g *pipeline.Group) error {
	impact, urgency := 2, 2
	if g.RootCause.Score >= 0.85 {
		impact, urgency = 1, 1
	} else if g.RootCause.Score >= 0.65 {
		impact, urgency = 1, 2
	}
	summary := fmt.Sprintf("[ITOM] Correlated Incident on %s (Group %s)", g.RootCause.CIID, g.GroupID)
	var checks []string
	for _, a := range g.Alerts {
		if a != nil && a.CheckName != "" {
			checks = append(checks, fmt.Sprintf("%s/%s (%s)", a.CIID, a.CheckName, a.Severity))
		}
	}
	desc := fmt.Sprintf(
		"Automated incident from ITOM correlation pipeline.\nTenant: %s\nGroup ID: %s\nRoot Cause CI: %s (score %.2f)\nAlert Count: %d (raw events: %d)\nSignals: %s",
		g.TenantID, g.GroupID, g.RootCause.CIID, g.RootCause.Score, len(g.Alerts), g.RawEvents, strings.Join(checks, ", "),
	)
	payload := map[string]interface{}{
		"type":        "incident",
		"title":       summary,
		"description": desc,
		"impact":      impact,
		"urgency":     urgency,
		"category":    "monitoring",
		"channel":     "monitoring",
	}
	var created struct {
		ID      string `json:"id"`
		Number  string `json:"number"`
		Status  string `json:"status"`
		Version int    `json:"version"`
	}
	status, err := b.doAuthedJSON(ctx, http.MethodPost, "/api/tickets", payload, &created)
	if err != nil {
		return err
	}
	if status < 200 || status >= 300 {
		return fmt.Errorf("itsm create incident HTTP %d", status)
	}
	if created.Version <= 0 {
		created.Version = 1
	}
	b.mu.Lock()
	b.tickets[g.GroupID] = ITSMTicketRef{
		TicketID: created.ID,
		Number:   created.Number,
		Status:   created.Status,
		Version:  created.Version,
		SyncedAt: time.Now().UTC(),
	}
	b.mu.Unlock()
	return nil
}

func (b *ITSMBridge) resolveIncident(ctx context.Context, g *pipeline.Group, ref ITSMTicketRef) error {
	// Fetch current ticket version to avoid optimistic-lock conflicts if updated in ITSM
	var current struct {
		Status  string `json:"status"`
		Version int    `json:"version"`
	}
	if st, err := b.doAuthedJSON(ctx, http.MethodGet, "/api/tickets/"+ref.TicketID, nil, &current); err == nil && st == 200 {
		ref.Status = current.Status
		ref.Version = current.Version
	}
	if ref.Status == "resolved" || ref.Status == "closed" {
		b.mu.Lock()
		b.tickets[g.GroupID] = ref
		b.mu.Unlock()
		return nil
	}
	// If ticket is still 'new' or 'assigned', move through valid transition(s) or directly to 'resolved'
	if ref.Status == "new" || ref.Status == "assigned" {
		var tr struct {
			Status  string `json:"status"`
			Version int    `json:"version"`
		}
		st, err := b.doAuthedJSON(ctx, http.MethodPost, "/api/tickets/"+ref.TicketID+"/transition", map[string]interface{}{
			"to":      "in_progress",
			"version": ref.Version,
			"note":    "ITOM automated remediation & monitoring correlation tracking active.",
		}, &tr)
		if err == nil && st >= 200 && st < 300 && tr.Version > 0 {
			ref.Status = tr.Status
			ref.Version = tr.Version
		}
	}
	var resolved struct {
		Status  string `json:"status"`
		Version int    `json:"version"`
	}
	st, err := b.doAuthedJSON(ctx, http.MethodPost, "/api/tickets/"+ref.TicketID+"/transition", map[string]interface{}{
		"to":      "resolved",
		"version": ref.Version,
		"note":    fmt.Sprintf("Auto-resolved by ITOM: correlation group %s cleared.", g.GroupID),
	}, &resolved)
	if err != nil {
		return err
	}
	if st < 200 || st >= 300 {
		return fmt.Errorf("itsm resolve incident HTTP %d", st)
	}
	b.mu.Lock()
	b.tickets[g.GroupID] = ITSMTicketRef{
		TicketID: ref.TicketID,
		Number:   ref.Number,
		Status:   "resolved",
		Version:  resolved.Version,
		SyncedAt: time.Now().UTC(),
	}
	b.mu.Unlock()
	return nil
}
