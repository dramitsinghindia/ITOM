// Package pipeline holds the alert pipeline core.
//
// This file provides PII and credential scrubbing for ingested event summaries
// and labels before storage or logging.

package pipeline

import (
	"regexp"
	"strings"
)

var (
	reBearer = regexp.MustCompile(`(?i)(bearer\s+)[A-Za-z0-9._\-]{8,}`)
	reSecret = regexp.MustCompile(`(?i)(password|passwd|secret|api[_-]?key|token)\s*[:=]\s*[^\s,;]+`)
	reEmail  = regexp.MustCompile(`[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}`)
	reSSN    = regexp.MustCompile(`\b\d{3}-\d{2}-\d{4}\b`)
)

// RedactSensitive strips credentials, bearer tokens, emails, and SSNs from text.
func RedactSensitive(s string) string {
	if s == "" {
		return ""
	}
	s = reBearer.ReplaceAllString(s, "${1}[REDACTED]")
	s = reSecret.ReplaceAllString(s, "${1}=[REDACTED]")
	s = reEmail.ReplaceAllString(s, "[REDACTED_EMAIL]")
	s = reSSN.ReplaceAllString(s, "[REDACTED_SSN]")
	return s
}

// RedactEvent scrubs sensitive data from an Event's summary and labels in place.
func RedactEvent(e *Event) {
	if e == nil {
		return
	}
	e.Summary = RedactSensitive(e.Summary)
	for k, v := range e.Labels {
		kl := strings.ToLower(k)
		if strings.Contains(kl, "password") || strings.Contains(kl, "secret") || strings.Contains(kl, "token") || strings.Contains(kl, "key") {
			e.Labels[k] = "[REDACTED]"
		} else {
			e.Labels[k] = RedactSensitive(v)
		}
	}
}
