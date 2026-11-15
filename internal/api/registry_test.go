package api

import (
	"fmt"
	"slices"
	"strings"
	"testing"
)

func TestParseRegistration(t *testing.T) {
	long := strings.Repeat("a", maxFCMToken)
	for body, wantErr := range map[string]string{ //nolint:gosec // made-up tokens, not credentials
		`{"token": "abc:DEF-123_x", "platform": "android"}`: "",
		`{"token": "abc", "platform": "ios"}`:               "",
		`{"token": "abc", "platform": "web"}`:               "",
		`{"token": "` + long + `", "platform": "web"}`:      "",
		`{"token": "` + long + `a", "platform": "web"}`:     "FCM registration token",
		`{"token": "abc", "platform": "ANDROID"}`:           "android, ios or web",
		`{"token": "abc", "platform": ""}`:                  "android, ios or web",
		`{"token": "abc"}`:                                  "platform is required",
		`{"platform": "android"}`:                           "token is required",
		`{"token": null, "platform": "android"}`:            "token is required",
		`{"token": "", "platform": "android"}`:              "FCM registration token",
		`{"token": "a b", "platform": "android"}`:           "FCM registration token",
		`{"token": "a\nb", "platform": "android"}`:          "FCM registration token",
		`{"token": "é", "platform": "android"}`:             "FCM registration token",
		`{"token": 12, "platform": "android"}`:              "wrong type",
		`{"token": "abc", "platform": "android", "x": 1}`:   "isn't allowed",
		`not json`: "JSON object",
		`{"token": "abc", "platform": "android"} {}`: "JSON object",
	} {
		token, platform, err := parseRegistration(strings.NewReader(body), true)
		switch {
		case wantErr == "" && err != nil:
			t.Errorf("%.60s: %v", body, err)
		case wantErr == "" && (token == "" || platform != strings.ToUpper(platform) || platform == ""):
			t.Errorf("%.60s: got %q, %q", body, token, platform)
		case wantErr != "" && (err == nil || !strings.Contains(err.Error(), wantErr)):
			t.Errorf("%.60s: error %v, want one containing %q", body, err, wantErr)
		}
	}
}

func TestParseUnregistration(t *testing.T) {
	if token, _, err := parseRegistration(strings.NewReader(`{"token": "abc"}`), false); err != nil || token != "abc" {
		t.Errorf("unregistering a token: %q, %v", token, err)
	}
	for body, wantErr := range map[string]string{
		`{"token": "abc", "platform": "android"}`: "platform isn't needed",
		`{}`:               "token is required",
		`{"token": "a b"}`: "FCM registration token",
	} {
		if _, _, err := parseRegistration(strings.NewReader(body), false); err == nil || !strings.Contains(err.Error(), wantErr) {
			t.Errorf("%s: error %v, want one containing %q", body, err, wantErr)
		}
	}
}

func TestParseFollows(t *testing.T) {
	f, err := parseFollows(strings.NewReader(`{"patient_ids": ["p2", "p1", "p2"], "wards": ["w", "w"]}`))
	if err != nil || !slices.Equal(f.PatientIDs, []string{"p1", "p2"}) || !slices.Equal(f.Wards, []string{"w"}) {
		t.Errorf("duplicates and order: %+v, %v; want sorted without duplicates", f, err)
	}
	if f, err := parseFollows(strings.NewReader(`{"patient_ids": [], "wards": []}`)); err != nil || len(f.PatientIDs)+len(f.Wards) != 0 {
		t.Errorf("following nothing: %+v, %v", f, err)
	}
	ids := func(n int) string {
		q := make([]string, n)
		for i := range q {
			q[i] = fmt.Sprintf("%q", fmt.Sprintf("id-%03d-%s", i, strings.Repeat("x", 120)))
		}
		return "[" + strings.Join(q, ",") + "]"
	}
	if _, err := parseFollows(strings.NewReader(`{"patient_ids": ` + ids(maxFollowedPatients) + `, "wards": ` + ids(maxFollowedWards) + `}`)); err != nil {
		t.Errorf("the most follows, with the longest IDs, were refused: %v", err)
	}
	for body, wantErr := range map[string]string{
		`{"patient_ids": ` + ids(maxFollowedPatients+1) + `, "wards": []}`: "at most",
		`{"patient_ids": [], "wards": ` + ids(maxFollowedWards+1) + `}`:    "at most",
		`{"patient_ids": ["p1"]}`:            "wards is required",
		`{"wards": []}`:                      "patient_ids is required",
		`{"patient_ids": null, "wards": []}`: "patient_ids is required",
		`{"patient_ids": [""], "wards": []}`: "1 to 128 bytes",
		`{"patient_ids": [], "wards": ["` + strings.Repeat("w", 129) + `"]}`: "1 to 128 bytes",
		`{"patient_ids": ["a\u0000b"], "wards": []}`:                         "control or formatting",
		`{"patient_ids": [], "wards": ["ward\n2"]}`:                          "control or formatting",
		`{"patient_ids": ["a\u202eb"], "wards": []}`:                         "control or formatting",
		`{"patient_ids": ["a\u200bb"], "wards": []}`:                         "control or formatting",
		`{"patient_ids": ["\ud800"], "wards": []}`:                           "control or formatting",
		"{\"patient_ids\": [\"a\xffb\"], \"wards\": []}":                     "control or formatting",
		`{"patient_ids": [1], "wards": []}`:                                  "wrong type",
		`{"patient_ids": [], "wards": [], "extra": []}`:                      "isn't allowed",
	} {
		if _, err := parseFollows(strings.NewReader(body)); err == nil || !strings.Contains(err.Error(), wantErr) {
			t.Errorf("%.60s: error %v, want one containing %q", body, err, wantErr)
		}
	}
	big := `{"patient_ids": [], "wards": [], "x": "` + strings.Repeat("a", maxRegistryBody) + `"}`
	if _, err := parseFollows(strings.NewReader(big)); err == nil || !strings.Contains(err.Error(), "bytes") {
		t.Errorf("an oversized body was accepted: %v", err)
	}
}

func TestUnknownMessage(t *testing.T) {
	for _, c := range []struct {
		e    unknownFollowsError
		want string
	}{
		{unknownFollowsError{patients: []string{"p1"}}, "no such patients: p1"},
		{unknownFollowsError{wards: []string{"w1", "w2"}}, "no patients in wards: w1, w2"},
		{unknownFollowsError{patients: []string{"p1"}, wards: []string{"w1"}}, "no such patients: p1; no patients in wards: w1"},
		{unknownFollowsError{patients: []string{"a", "b", "c", "d", "e", "f", "g"}}, "no such patients: a, b, c, d, e and 2 more"},
	} {
		if got := unknownMessage(&c.e); got != c.want {
			t.Errorf("unknownMessage(%+v) = %q, want %q", c.e, got, c.want)
		}
	}
}
