package api

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"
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
// default's bound by leaving it out. expect is what the client saw of the
// rule it's replacing, if it said.
type thresholdEdit struct {
	MinValue, MaxValue *float64
	expect             expectation
}

// editBody is thresholdEdit as sent.
type editBody struct {
	MinValue          *float64   `json:"min_value"`
	MaxValue          *float64   `json:"max_value"`
	ExpectedMin       *float64   `json:"expected_min"`
	ExpectedMax       *float64   `json:"expected_max"`
	ExpectedUpdatedAt *time.Time `json:"expected_updated_at"`
}

// editKeyNames are editBody's fields, as sent.
var editKeyNames = []string{"min_value", "max_value", "expected_min", "expected_max", "expected_updated_at"}

var editKeys = func() map[string]bool {
	m := map[string]bool{}
	for _, k := range editKeyNames {
		m[k] = true
	}
	return m
}()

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
	// The decoder below matches names regardless of case, so a key like
	// Expected_Min would be decoded but missed by the checks of which keys are
	// present: an edit meant to be conditional would then go ahead anyway.
	// Sorted, so the reply names the same key every time.
	for _, k := range slices.Sorted(maps.Keys(keys)) {
		if !editKeys[k] {
			return thresholdEdit{}, fmt.Errorf("%q isn't a field of a threshold edit: they're %s", k, strings.Join(editKeyNames, ", "))
		}
	}
	if v, ok := keys["expected_updated_at"]; ok && string(v) == "null" {
		return thresholdEdit{}, errors.New("expected_updated_at must be the rule's updated_at, or left out")
	}
	var b editBody
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&b); err != nil {
		return thresholdEdit{}, errors.New("min_value, max_value, expected_min and expected_max must be numbers or null, and expected_updated_at an RFC 3339 time")
	}
	e := thresholdEdit{MinValue: b.MinValue, MaxValue: b.MaxValue, expect: expectation{updatedAt: b.ExpectedUpdatedAt}}
	_, hasMin := keys["expected_min"]
	_, hasMax := keys["expected_max"]
	if e.expect.bounds, err = expectedBounds(hasMin, hasMax, b.ExpectedMin, b.ExpectedMax); err != nil {
		return thresholdEdit{}, err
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
	if !e.expect.given() {
		return thresholdEdit{}, errUnconditional
	}
	return e, nil
}

// expectation is what a client saw of the rule in force that its edit
// replaces (#47): the bounds, the time it was last changed, or both. The edit
// goes ahead only if the rule still matches every part given.
type expectation struct {
	bounds    *bounds
	updatedAt *time.Time
}

// given reports whether e says anything about the rule.
func (e expectation) given() bool { return e.bounds != nil || e.updatedAt != nil }

// errUnconditional refuses an edit that doesn't say which rule it replaces:
// it would overwrite an edit made since the client loaded the rule. #47 left
// the expected values optional until the dashboard sent them, which it does
// now (#76). Its message is safe to show to the client.
var errUnconditional = errors.New("expected_min and expected_max, or expected_updated_at, are required: the rule as it was loaded, so an edit made since isn't overwritten")

// staleError is an edit's expectation not matching the rule in force, now
// cur.
type staleError struct{ cur bounds }

func (e *staleError) Error() string { return "the rule in force isn't the one expected" }

// message describes the rule in force for the client.
func (e *staleError) message() string {
	var alerts []string
	if e.cur.min != nil {
		alerts = append(alerts, fmt.Sprintf("below %g", *e.cur.min))
	}
	if e.cur.max != nil {
		alerts = append(alerts, fmt.Sprintf("above %g", *e.cur.max))
	}
	return fmt.Sprintf("this rule has changed since it was loaded: it now alerts %s. Load it again, and check the change, before saving it",
		strings.Join(alerts, " and "))
}

// check returns a *staleError unless the rule in force, with bounds cur and
// last changed at, matches e.
func (e expectation) check(cur bounds, at time.Time) error {
	if e.bounds != nil && (!sameBound(e.bounds.min, cur.min) || !sameBound(e.bounds.max, cur.max)) ||
		e.updatedAt != nil && !e.updatedAt.Equal(at) {
		return &staleError{cur: cur}
	}
	return nil
}

// sameBound reports whether two bounds are equal, nil being none. Bounds
// are compared exactly: a client sends back the numbers it was given, which
// JSON carries without loss.
func sameBound(a, b *float64) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return *a == *b
}

// expectedBounds returns the expected bounds of an edit, given both or
// neither.
func expectedBounds(hasMin, hasMax bool, minV, maxV *float64) (*bounds, error) {
	if hasMin != hasMax {
		return nil, errors.New("expected_min and expected_max must be given together (use null for no bound)")
	}
	if !hasMin {
		return nil, nil
	}
	return &bounds{minV, maxV}, nil
}

// parseExpectation reads a reset's expectation from its query: the same
// names as an edit's body, with null for no bound. Its error is safe to show
// to the client.
func parseExpectation(q url.Values) (expectation, error) {
	for _, k := range []string{"expected_min", "expected_max", "expected_updated_at"} {
		if len(q[k]) > 1 {
			return expectation{}, fmt.Errorf("%s is given more than once", k)
		}
	}
	bound := func(k string) (*float64, error) {
		v := q.Get(k)
		if v == "null" {
			return nil, nil
		}
		f, err := strconv.ParseFloat(v, 64)
		if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
			return nil, fmt.Errorf("%s must be a number or null", k)
		}
		return &f, nil
	}
	var e expectation
	if q.Has("expected_min") && q.Has("expected_max") {
		minV, err := bound("expected_min")
		if err != nil {
			return expectation{}, err
		}
		maxV, err := bound("expected_max")
		if err != nil {
			return expectation{}, err
		}
		e.bounds = &bounds{minV, maxV}
	} else if _, err := expectedBounds(q.Has("expected_min"), q.Has("expected_max"), nil, nil); err != nil {
		return expectation{}, err
	}
	if q.Has("expected_updated_at") {
		at, err := time.Parse(time.RFC3339Nano, q.Get("expected_updated_at"))
		if err != nil {
			return expectation{}, errors.New("expected_updated_at must be an RFC 3339 time, as the rule's updated_at")
		}
		e.updatedAt = &at
	}
	if !e.given() {
		return expectation{}, errUnconditional
	}
	return e, nil
}
