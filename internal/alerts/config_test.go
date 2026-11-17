package alerts

import "testing"

func TestCheckEndpoint(t *testing.T) {
	for endpoint, ok := range map[string]bool{
		"https://fcm.googleapis.com":      true,
		"https://fcm.googleapis.com/":     true,
		"http://127.0.0.1:41234":          true,
		"http://localhost:8080":           true,
		"http://[::1]:8080":               true,
		"http://fcm.googleapis.com":       false,
		"http://10.0.0.5:8080":            false,
		"ftp://fcm.googleapis.com":        false,
		"https://user:pw@fcm.example.com": false,
		"https://fcm.googleapis.com/v1":   false,
		"https://fcm.googleapis.com/?x=1": false,
		"fcm.googleapis.com":              false,
		"":                                false,
	} {
		if err := checkEndpoint(endpoint); (err == nil) != ok {
			t.Errorf("checkEndpoint(%q) = %v, want ok %v", endpoint, err, ok)
		}
	}
}
