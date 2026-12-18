// Package pipeline holds the alert pipeline core.
//
// This file provides pluggable webhook payload normalizers that map external
// monitoring tools (Prometheus Alertmanager, Datadog, AWS CloudWatch, generic
// webhooks) into the Common Event Model (Event).

package pipeline

import (
	"encoding/json"
	"errors"
	"strings"
	"time"
)

type alertmanagerPayload struct {
	Alerts []struct {
		Status      string            `json:"status"` // "firing" or "resolved"
		Labels      map[string]string `json:"labels"`
		Annotations map[string]string `json:"annotations"`
		StartsAt    time.Time         `json:"startsAt"`
	} `json:"alerts"`
}

// ParseAlertmanagerWebhook normalizes a Prometheus Alertmanager webhook JSON body.
func ParseAlertmanagerWebhook(body []byte) ([]Event, error) {
	var p alertmanagerPayload
	if err := json.Unmarshal(body, &p); err != nil {
		return nil, err
	}
	if len(p.Alerts) == 0 {
		return nil, errors.New("alertmanager payload contains no alerts")
	}
	out := make([]Event, 0, len(p.Alerts))
	for _, a := range p.Alerts {
		node := firstNonEmpty(a.Labels["node"], a.Labels["instance"], a.Labels["pod"], a.Labels["service"], "unknown-node")
		check := firstNonEmpty(a.Labels["alertname"], "AlertmanagerAlert")
		sev := mapSeverity(a.Labels["severity"])
		if strings.EqualFold(a.Status, "resolved") {
			sev = SevClear
		}
		summary := firstNonEmpty(a.Annotations["summary"], a.Annotations["description"], check)
		evClass := inferEventClass(check, a.Labels["event_class"])
		out = append(out, Event{
			SourceSys:  "alertmanager",
			ObservedAt: a.StartsAt,
			Severity:   sev,
			EventClass: evClass,
			MetricName: a.Labels["metric"],
			CheckName:  check,
			Node:       node,
			CIID:       a.Labels["ci_id"],
			Summary:    summary,
			Labels:     a.Labels,
		})
	}
	return out, nil
}

type datadogPayload struct {
	ID          string   `json:"id"`
	Title       string   `json:"title"`
	AlertStatus string   `json:"alert_status"` // e.g. "Triggered", "Recovered"
	AlertType   string   `json:"alert_type"`   // "error", "warning", "info", "success"
	Priority    string   `json:"priority"`     // "normal", "low", "P1".."P5"
	Host        string   `json:"hostname"`
	Metric      string   `json:"alert_metric"`
	Body        string   `json:"body"`
	Tags        []string `json:"tags"`
	EventClass  string   `json:"event_class"`
	CIID        string   `json:"ci_id"`
}

// ParseDatadogWebhook normalizes a Datadog monitor webhook payload.
func ParseDatadogWebhook(body []byte) ([]Event, error) {
	var d datadogPayload
	if err := json.Unmarshal(body, &d); err != nil {
		return nil, err
	}
	if d.Title == "" && d.Metric == "" {
		return nil, errors.New("datadog payload missing title and metric")
	}
	labels := map[string]string{}
	for _, tag := range d.Tags {
		if idx := strings.IndexByte(tag, ':'); idx > 0 {
			labels[tag[:idx]] = tag[idx+1:]
		}
	}
	node := firstNonEmpty(d.Host, labels["host"], labels["node"], labels["service"], "unknown-node")
	ciID := firstNonEmpty(d.CIID, labels["ci_id"])
	sev := mapSeverity(firstNonEmpty(d.Priority, d.AlertType))
	if strings.EqualFold(d.AlertStatus, "Recovered") || strings.EqualFold(d.AlertType, "success") {
		sev = SevClear
	}
	check := firstNonEmpty(d.Title, d.Metric)
	return []Event{{
		SourceSys:  "datadog",
		Severity:   sev,
		EventClass: inferEventClass(check, firstNonEmpty(d.EventClass, labels["event_class"])),
		MetricName: d.Metric,
		CheckName:  check,
		Node:       node,
		CIID:       ciID,
		Summary:    firstNonEmpty(d.Body, d.Title),
		Labels:     labels,
	}}, nil
}

type cloudwatchPayload struct {
	AlarmName      string `json:"AlarmName"`
	NewStateValue  string `json:"NewStateValue"` // "ALARM", "OK", "INSUFFICIENT_DATA"
	NewStateReason string `json:"NewStateReason"`
	Trigger        struct {
		MetricName string `json:"MetricName"`
		Namespace  string `json:"Namespace"`
		Dimensions []struct {
			Name  string `json:"name"`
			Value string `json:"value"`
		} `json:"Dimensions"`
	} `json:"Trigger"`
}

// ParseCloudWatchWebhook normalizes an AWS CloudWatch Alarm JSON payload.
func ParseCloudWatchWebhook(body []byte) ([]Event, error) {
	var cw cloudwatchPayload
	if err := json.Unmarshal(body, &cw); err != nil {
		return nil, err
	}
	if cw.AlarmName == "" {
		return nil, errors.New("cloudwatch payload missing AlarmName")
	}
	labels := map[string]string{"namespace": cw.Trigger.Namespace}
	var node string
	for _, dim := range cw.Trigger.Dimensions {
		labels[dim.Name] = dim.Value
		if node == "" && (strings.EqualFold(dim.Name, "InstanceId") || strings.EqualFold(dim.Name, "DBInstanceIdentifier") || strings.EqualFold(dim.Name, "ServiceName") || strings.EqualFold(dim.Name, "node")) {
			node = dim.Value
		}
	}
	if node == "" {
		node = firstNonEmpty(labels["ci_id"], "aws-resource")
	}
	sev := SevMajor
	switch strings.ToUpper(cw.NewStateValue) {
	case "OK":
		sev = SevClear
	case "ALARM":
		sev = SevCritical
	case "INSUFFICIENT_DATA":
		sev = SevWarning
	}
	return []Event{{
		SourceSys:  "cloudwatch",
		Severity:   sev,
		EventClass: inferEventClass(cw.AlarmName+" "+cw.Trigger.MetricName, ""),
		MetricName: cw.Trigger.MetricName,
		CheckName:  cw.AlarmName,
		Node:       node,
		CIID:       labels["ci_id"],
		Summary:    firstNonEmpty(cw.NewStateReason, cw.AlarmName),
		Labels:     labels,
	}}, nil
}

func mapSeverity(raw string) Severity {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "critical", "crit", "p1", "page", "fatal":
		return SevCritical
	case "major", "high", "error", "p2":
		return SevMajor
	case "minor", "medium", "p3":
		return SevMinor
	case "warning", "warn", "low", "p4":
		return SevWarning
	case "info", "p5":
		return SevInfo
	case "clear", "ok", "resolved":
		return SevClear
	default:
		return SevMajor
	}
}

func inferEventClass(text, explicit string) string {
	if explicit != "" {
		return explicit
	}
	l := strings.ToLower(text)
	switch {
	case strings.Contains(l, "down") || strings.Contains(l, "unreach") || strings.Contains(l, "avail"):
		return "availability"
	case strings.Contains(l, "cpu") || strings.Contains(l, "mem") || strings.Contains(l, "disk") || strings.Contains(l, "sat"):
		return "saturation"
	case strings.Contains(l, "lat") || strings.Contains(l, "slow") || strings.Contains(l, "timeout"):
		return "latency"
	case strings.Contains(l, "err") || strings.Contains(l, "5xx") || strings.Contains(l, "fail"):
		return "errors"
	default:
		return "availability"
	}
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}
