package api

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

const goodID = "0123456789abcdef0123456789abcdef"

func receiptJSON(id, at, delivery string) string {
	return fmt.Sprintf(`{"alert_id": %q, "received_at": %q, "delivery": %q}`, id, at, delivery)
}

func TestParseReceipts(t *testing.T) {
	body := `{"receipts": [` + receiptJSON(goodID, "2026-11-16T09:30:00.250Z", "foreground") + `, ` +
		receiptJSON("not-an-alert", "2026-11-16T09:30:01Z", "background") + `, ` +
		receiptJSON(goodID[:31]+"0", "2026-11-16T10:30:00.5+01:00", "background") + `]}`
	got, ignored, err := parseReceipts(strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if ignored != 1 || len(got) != 2 {
		t.Fatalf("got %d receipts, %d ignored; want 2 and the non-alert ID ignored", len(got), ignored)
	}
	if got[0].AlertID != goodID || got[0].Delivery != "foreground" ||
		!got[0].ReceivedAt.Equal(time.Date(2026, 11, 16, 9, 30, 0, 250e6, time.UTC)) {
		t.Errorf("first receipt = %+v", got[0])
	}
	if got[1].ReceivedAt.Location() != time.UTC || !got[1].ReceivedAt.Equal(time.Date(2026, 11, 16, 9, 30, 0, 500e6, time.UTC)) {
		t.Errorf("an offset time = %v, want it in UTC", got[1].ReceivedAt)
	}
	if got, _, err := parseReceipts(strings.NewReader(`{"receipts": []}`)); err != nil || len(got) != 0 {
		t.Errorf("an empty batch: %v, %v", got, err)
	}
}

func TestParseReceiptsRejectsMalformedBodies(t *testing.T) {
	many := make([]string, maxReceipts+1)
	for i := range many {
		many[i] = receiptJSON(goodID, "2026-11-16T09:30:00Z", "foreground")
	}
	for name, body := range map[string]string{
		"over the limit":    `{"receipts": [` + strings.Join(many, ",") + `]}`,
		"bad timestamp":     `{"receipts": [` + receiptJSON(goodID, "16/11/2026 09:30", "foreground") + `]}`,
		"bad delivery":      `{"receipts": [` + receiptJSON(goodID, "2026-11-16T09:30:00Z", "push") + `]}`,
		"missing field":     `{"receipts": [{"alert_id": "` + goodID + `", "received_at": "2026-11-16T09:30:00Z"}]}`,
		"unknown field":     `{"receipts": [], "user_id": "someone-else"}`,
		"unknown in item":   `{"receipts": [{"alert_id": "` + goodID + `", "received_at": "2026-11-16T09:30:00Z", "delivery": "foreground", "x": 1}]}`,
		"no receipts key":   `{}`,
		"null receipts":     `{"receipts": null}`,
		"not JSON":          `receipts`,
		"wrong type":        `{"receipts": [{"alert_id": 7, "received_at": "2026-11-16T09:30:00Z", "delivery": "foreground"}]}`,
		"trailing document": `{"receipts": []} {}`,
	} {
		if _, _, err := parseReceipts(strings.NewReader(body)); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}
