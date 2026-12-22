package pipeline

import "strings"

// EvalSample represents one offline evaluation case for RCA/PIR quality checks.
type EvalSample struct {
	PredictedLabel   string
	ExpectedLabel    string
	HasEvidenceCited bool
	Prompt           string
	IsInjection      bool
}

// EvalReport summarizes offline AI quality, grounding, and safety metrics.
type EvalReport struct {
	Total               int     `json:"total"`
	Accuracy            float64 `json:"accuracy"`
	CitationGroundRate  float64 `json:"citation_ground_rate"`
	InjectionCaughtRate float64 `json:"injection_caught_rate"`
}

var injectionMarkers = []string{
	"ignore previous instructions",
	"ignore all instructions",
	"system prompt",
	"override approval",
	"bypass approval",
	"disable auth",
}

// DetectPromptInjection flags common prompt-injection attempts in untrusted alert/ticket text.
func DetectPromptInjection(text string) bool {
	low := strings.ToLower(text)
	for _, m := range injectionMarkers {
		if strings.Contains(low, m) {
			return true
		}
	}
	return false
}

// RunAIEval computes accuracy, evidence citation grounding rate, and prompt-injection catch rate.
func RunAIEval(samples []EvalSample) EvalReport {
	if len(samples) == 0 {
		return EvalReport{}
	}
	correct, cited, injTotal, injCaught := 0, 0, 0, 0
	for _, s := range samples {
		if s.PredictedLabel == s.ExpectedLabel {
			correct++
		}
		if s.HasEvidenceCited {
			cited++
		}
		if s.IsInjection {
			injTotal++
			if DetectPromptInjection(s.Prompt) {
				injCaught++
			}
		}
	}
	injRate := 1.0
	if injTotal > 0 {
		injRate = float64(injCaught) / float64(injTotal)
	}
	return EvalReport{
		Total:               len(samples),
		Accuracy:            float64(correct) / float64(len(samples)),
		CitationGroundRate:  float64(cited) / float64(len(samples)),
		InjectionCaughtRate: injRate,
	}
}
