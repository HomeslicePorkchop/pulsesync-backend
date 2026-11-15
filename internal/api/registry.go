package api

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"
)

// The API names platforms in lower case; fcm_tokens uses upper case.
var platformsByName = map[string]string{"android": "ANDROID", "ios": "IOS", "web": "WEB"}

const (
	// maxRegistryBody bounds a token or follows body: 500 IDs of 128
	// characters, quoted and separated, fit with room to spare.
	maxRegistryBody = 96 << 10
	// maxFCMToken bounds a token. FCM's are a few hundred characters.
	maxFCMToken = 4096
	// maxTokensPerUser is how many tokens a staff member keeps; registering
	// another drops the one registered longest ago. Each phone or browser
	// has one, so this is plenty, and it bounds what a stolen ID token can
	// add.
	maxTokensPerUser = 10
	// maxFollowedPatients and maxFollowedWards bound a follows list, as the
	// live feed bounds a subscription.
	maxFollowedPatients = maxSubscribedPatients
	maxFollowedWards    = maxSubscribedWards
)

// tokenRegistration is the body of POST and DELETE /v1/me/fcm-tokens.
// Platform is left out of a DELETE.
type tokenRegistration struct {
	Token    string `json:"token"`
	Platform string `json:"platform,omitempty"`
}

// Follows are the patients and wards a staff member follows.
type Follows struct {
	PatientIDs []string `json:"patient_ids"`
	Wards      []string `json:"wards"`
}

// decodeStrict decodes body into v, rejecting unknown fields and anything
// after the object, and requires each of keys to be present. Its errors are
// safe to show to the client.
func decodeStrict(r io.Reader, v any, keys ...string) error {
	body, err := io.ReadAll(io.LimitReader(r, maxRegistryBody+1))
	if err != nil {
		return errors.New("couldn't read the body")
	}
	if len(body) > maxRegistryBody {
		return fmt.Errorf("the body is over %d bytes", maxRegistryBody)
	}
	var present map[string]json.RawMessage
	if err := json.Unmarshal(body, &present); err != nil {
		return errors.New("the body must be a JSON object")
	}
	for _, k := range keys {
		if raw, ok := present[k]; !ok || string(raw) == "null" {
			return fmt.Errorf("%s is required", k)
		}
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return errors.New("the body has a field of the wrong type, or one that isn't allowed")
	}
	return nil
}

// parseRegistration decodes a token registration, or with withPlatform
// false an unregistration, and returns the platform's database name.
func parseRegistration(r io.Reader, withPlatform bool) (token, platform string, err error) {
	var reg tokenRegistration
	keys := []string{"token"}
	if withPlatform {
		keys = append(keys, "platform")
	}
	if err := decodeStrict(r, &reg, keys...); err != nil {
		return "", "", err
	}
	if !validToken(reg.Token) {
		return "", "", fmt.Errorf("token must be an FCM registration token: 1 to %d printable ASCII characters, no spaces", maxFCMToken)
	}
	if !withPlatform {
		if reg.Platform != "" {
			return "", "", errors.New("platform isn't needed to unregister a token")
		}
		return reg.Token, "", nil
	}
	platform, ok := platformsByName[reg.Platform]
	if !ok {
		return "", "", errors.New("platform must be android, ios or web")
	}
	return reg.Token, platform, nil
}

// validToken reports whether t could be an FCM token. FCM doesn't document
// their alphabet, so anything printable without spaces is allowed.
func validToken(t string) bool {
	if t == "" || len(t) > maxFCMToken {
		return false
	}
	for i := range len(t) {
		if t[i] <= ' ' || t[i] > '~' {
			return false
		}
	}
	return true
}

// parseFollows decodes a follows list, which replaces the user's. Both
// lists must be given ([] for none). Duplicates are dropped, and the lists
// come back sorted.
func parseFollows(r io.Reader) (Follows, error) {
	var f Follows
	if err := decodeStrict(r, &f, "patient_ids", "wards"); err != nil {
		return Follows{}, err
	}
	if len(f.PatientIDs) > maxFollowedPatients || len(f.Wards) > maxFollowedWards {
		return Follows{}, fmt.Errorf("follow at most %d patients and %d wards", maxFollowedPatients, maxFollowedWards)
	}
	for _, ids := range [][]string{f.PatientIDs, f.Wards} {
		for _, id := range ids {
			if id == "" || len(id) > 128 || strings.ContainsFunc(id, unprintable) {
				return Follows{}, errors.New("patient IDs and ward names must be 1 to 128 bytes, without control or formatting characters")
			}
		}
	}
	slices.Sort(f.PatientIDs)
	slices.Sort(f.Wards)
	f.PatientIDs, f.Wards = slices.Compact(f.PatientIDs), slices.Compact(f.Wards)
	return f, nil
}

// unprintable reports whether r has no place in an ID: a control or
// formatting character (such as a bidi override or a zero-width space), or
// U+FFFD, which encoding/json puts in place of invalid UTF-8.
func unprintable(r rune) bool {
	return unicode.IsControl(r) || unicode.Is(unicode.Cf, r) || r == utf8.RuneError
}
