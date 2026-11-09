package api

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"strings"
)

// The API names metrics and severities in lower case; the thresholds table
// uses pulsesync.v1's enum names without their prefix.
var (
	metricsByName    = map[string]string{"heart_rate": "HEART_RATE", "spo2": "SPO2", "temperature": "TEMPERATURE"}
	severitiesByName = map[string]string{"warning": "WARNING", "critical": "CRITICAL"}
)

func apiMetric(db string) string   { return strings.ToLower(db) }
func apiSeverity(db string) string { return strings.ToLower(db) }

// plausible bounds a threshold may be set within, per metric (database
// name), in the metric's unit: anything outside is a typo, not a clinical
// choice.
var plausible = map[string][2]float64{
	"HEART_RATE":  {0, 300},
	"SPO2":        {0, 100},
	"TEMPERATURE": {25, 45},
}

// thresholdEdit is the body of PUT .../thresholds/{metric}/{severity}.
// Both bounds must be given, null to have none, so an edit never drops a
// default's bound by leaving it out.
type thresholdEdit struct {
	MinValue *float64 `json:"min_value"`
	MaxValue *float64 `json:"max_value"`
}

// maxEditBody bounds a threshold edit's body.
const maxEditBody = 4 << 10

// parseEdit decodes and validates an edit of a metric's (database name)
// threshold. Its error is safe to show to the client.
func parseEdit(r io.Reader, metric string) (thresholdEdit, error) {
	body, err := io.ReadAll(io.LimitReader(r, maxEditBody+1))
	if err != nil {
		return thresholdEdit{}, errors.New("couldn't read the body")
	}
	if len(body) > maxEditBody {
		return thresholdEdit{}, fmt.Errorf("the body is over %d bytes", maxEditBody)
	}
	// Check both keys are present: a missing key and null both decode to nil.
	var keys map[string]json.RawMessage
	if err := json.Unmarshal(body, &keys); err != nil {
		return thresholdEdit{}, errors.New(`the body must be a JSON object like {"min_value": 90, "max_value": null}`)
	}
	for _, k := range []string{"min_value", "max_value"} {
		if _, ok := keys[k]; !ok {
			return thresholdEdit{}, fmt.Errorf("%s is required (use null for no bound)", k)
		}
	}
	var e thresholdEdit
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&e); err != nil {
		return thresholdEdit{}, errors.New("min_value and max_value must be numbers or null, and no other fields are allowed")
	}
	if e.MinValue == nil && e.MaxValue == nil {
		return thresholdEdit{}, errors.New("at least one of min_value and max_value must be set")
	}
	lo, hi := plausible[metric][0], plausible[metric][1]
	for _, v := range []*float64{e.MinValue, e.MaxValue} {
		if v != nil && (math.IsNaN(*v) || *v < lo || *v > hi) {
			return thresholdEdit{}, fmt.Errorf("bounds for %s must be from %g to %g", apiMetric(metric), lo, hi)
		}
	}
	if e.MinValue != nil && e.MaxValue != nil && *e.MinValue >= *e.MaxValue {
		return thresholdEdit{}, errors.New("min_value must be below max_value")
	}
	return e, nil
}
