package pipeline

import (
	"fmt"
	"sort"
	"strings"
)

// PIRLogSummary is a compact, evidence-cited log cluster summary passed into PIR drafting.
type PIRLogSummary struct {
	Template string   `json:"template"`
	Count    int      `json:"count"`
	Services []string `json:"services"`
}

// GroundedPIRDraft is a structured Post-Incident Review draft citing exact
// alert, change, and log template identifiers.
type GroundedPIRDraft struct {
	GroupID             string   `json:"group_id"`
	TenantID            string   `json:"tenant_id"`
	Title               string   `json:"title"`
	Summary             string   `json:"summary"`
	ProbableRootCause   string   `json:"probable_root_cause"`
	ContributingFactors []string `json:"contributing_factors"`
	ActionItems         []string `json:"action_items"`
	EvidenceIDs         []string `json:"evidence_ids"`
	RequiresHumanReview bool     `json:"requires_human_review"`
}

// GenerateGroundedPIR constructs a deterministic, PII-redacted PIR draft strictly
// grounded in the supplied group alerts, recent changes, and clustered log templates.
func GenerateGroundedPIR(g *Group, recentChanges []string, logSummaries []PIRLogSummary) GroundedPIRDraft {
	if g == nil {
		return GroundedPIRDraft{RequiresHumanReview: true}
	}
	rootCI := "unknown"
	rootScore := 0.0
	if g.RootCause != nil && g.RootCause.CIID != "" {
		rootCI = g.RootCause.CIID
		rootScore = g.RootCause.Score
	}

	alertIDs := make([]string, 0, len(g.Alerts))
	for id := range g.Alerts {
		alertIDs = append(alertIDs, id)
	}
	sort.Strings(alertIDs)

	evidence := make([]string, 0, len(alertIDs)+len(recentChanges)+len(logSummaries))
	for _, id := range alertIDs {
		evidence = append(evidence, "alert:"+id)
	}
	for _, chg := range recentChanges {
		if strings.TrimSpace(chg) != "" {
			evidence = append(evidence, "change:"+strings.TrimSpace(chg))
		}
	}
	factors := make([]string, 0, len(recentChanges)+len(logSummaries))
	for _, chg := range recentChanges {
		if c := strings.TrimSpace(chg); c != "" {
			factors = append(factors, fmt.Sprintf("Recent change %s preceded incident window.", RedactSensitive(c)))
		}
	}
	for i, ls := range logSummaries {
		evidence = append(evidence, fmt.Sprintf("log-cluster:%d", i+1))
		factors = append(factors, fmt.Sprintf("Log cluster #%d (%dx on %s): %s", i+1, ls.Count, strings.Join(ls.Services, ","), RedactSensitive(ls.Template)))
	}

	actions := []string{
		fmt.Sprintf("Review alerting thresholds and runbook coverage for root-cause CI %s.", rootCI),
		"Confirm all cited contributing changes have automated rollback verification.",
	}
	if len(logSummaries) > 0 {
		actions = append(actions, "Add proactive log-template spike alert for the top recurring error signature.")
	}

	return GroundedPIRDraft{
		GroupID:  g.GroupID,
		TenantID: g.TenantID,
		Title:    fmt.Sprintf("PIR: Incident %s (root cause %s)", g.GroupID, rootCI),
		Summary: fmt.Sprintf(
			"Correlated %d alert(s) from %d raw event(s) for tenant %s. Probable root cause: %s (confidence %.2f).",
			len(g.Alerts), g.RawEvents, g.TenantID, rootCI, rootScore,
		),
		ProbableRootCause:   fmt.Sprintf("%s (score %.2f, cited alerts: %d)", rootCI, rootScore, len(alertIDs)),
		ContributingFactors: factors,
		ActionItems:         actions,
		EvidenceIDs:         evidence,
		RequiresHumanReview: true,
	}
}
