package minetric

import (
	"encoding/json"
	"testing"
	"time"
)

// The wire format of every builder, as shared/events.ts reads it.
func TestEventsOnTheWire(t *testing.T) {
	c := &Client{game: "lanternfall", now: func() time.Time { return testNow }}
	notch := Player{ID: "069a79f4-44e9-4726-a5be-fca90e38aaf5", Name: "Notch"}
	p := Player{ID: "069a79f4-44e9-4726-a5be-fca90e38aaf5"}
	start := time.Date(2026, 12, 3, 19, 4, 11, 0, time.FixedZone("CET", 3600))
	end := time.Date(2026, 12, 3, 19, 10, 0, 999_999_999, time.UTC)
	paidAt := time.Date(2025, 6, 2, 15, 47, 12, 0, time.UTC)

	for _, test := range []struct {
		name  string
		event Event
		want  string
	}{
		{"joined", Joined(notch, JoinedData{Host: "pixelwren.lanternfall.example", IP: "203.0.113.7", Auth: AuthAuthenticated}).WithID("join-1"),
			`{"id": "join-1", "type": "player.joined", "at": "2026-12-03T18:04:11.123Z",
			  "player": {"id": "069a79f4-44e9-4726-a5be-fca90e38aaf5", "name": "Notch"},
			  "data": {"host": "pixelwren.lanternfall.example", "ip": "203.0.113.7", "auth": "authenticated"}}`},
		{"joined with a client", Joined(p, JoinedData{Host: "h", IP: "::1", Client: "fabric"}).WithID("j"),
			`{"id": "j", "type": "player.joined", "at": "2026-12-03T18:04:11.123Z", "player": {"id": "069a79f4-44e9-4726-a5be-fca90e38aaf5"},
			  "data": {"host": "h", "ip": "::1", "client": "fabric"}}`},
		{"session", Session(p, SessionData{StartedAt: start, EndedAt: end, ActiveSeconds: Seconds(3420 * time.Second)}).WithID("s"),
			`{"id": "s", "type": "player.session", "at": "2026-12-03T19:10:00.999Z", "player": {"id": "069a79f4-44e9-4726-a5be-fca90e38aaf5"},
			  "data": {"started_at": "2026-12-03T18:04:11Z", "ended_at": "2026-12-03T19:10:00.999Z", "active_seconds": 3420}}`},
		{"session idle", Session(p, SessionData{StartedAt: start, EndedAt: end, ActiveSeconds: Seconds(0)}).WithID("s"),
			`{"id": "s", "type": "player.session", "at": "2026-12-03T19:10:00.999Z", "player": {"id": "069a79f4-44e9-4726-a5be-fca90e38aaf5"},
			  "data": {"started_at": "2026-12-03T18:04:11Z", "ended_at": "2026-12-03T19:10:00.999Z", "active_seconds": 0}}`},
		{"session, active time unknown", Session(p, SessionData{StartedAt: start, EndedAt: end}).WithID("s"),
			`{"id": "s", "type": "player.session", "at": "2026-12-03T19:10:00.999Z", "player": {"id": "069a79f4-44e9-4726-a5be-fca90e38aaf5"},
			  "data": {"started_at": "2026-12-03T18:04:11Z", "ended_at": "2026-12-03T19:10:00.999Z"}}`},
		{"milestone", Milestone(p, "tutorial_done").WithID("m"),
			`{"id": "m", "type": "player.milestone", "at": "2026-12-03T18:04:11.123Z", "player": {"id": "069a79f4-44e9-4726-a5be-fca90e38aaf5"},
			  "data": {"key": "tutorial_done"}}`},
		{"survey partner", SurveyPartner(p, "pixelwren").WithID("v"),
			`{"id": "v", "type": "player.survey", "at": "2026-12-03T18:04:11.123Z", "player": {"id": "069a79f4-44e9-4726-a5be-fca90e38aaf5"},
			  "data": {"partner": "pixelwren"}}`},
		{"survey source", SurveySource(p, "77e0c1a2-5b3d-4e8f-9a10-6b2c3d4e5f60").WithID("v"),
			`{"id": "v", "type": "player.survey", "at": "2026-12-03T18:04:11.123Z", "player": {"id": "069a79f4-44e9-4726-a5be-fca90e38aaf5"},
			  "data": {"source": "77e0c1a2-5b3d-4e8f-9a10-6b2c3d4e5f60"}}`},
		{"purchase", Purchase(p, PurchaseData{Provider: "tebex", Transaction: "tbx-81723", Line: "1", Product: Product{ID: "5412", Name: "VIP 30 days"},
			Gross: 999, Tax: 166, Currency: "EUR", Code: "pixelwren"}).WithID("b").WithAt(paidAt),
			`{"id": "b", "type": "purchase", "at": "2025-06-02T15:47:12Z", "player": {"id": "069a79f4-44e9-4726-a5be-fca90e38aaf5"},
			  "data": {"provider": "tebex", "transaction": "tbx-81723", "line": "1", "product": {"id": "5412", "name": "VIP 30 days"},
			           "gross": 999, "tax": 166, "currency": "EUR", "code": "pixelwren"}}`},
		{"free purchase without tax", Purchase(p, PurchaseData{Provider: "centapp", Transaction: "c1", Line: "a", Product: Product{ID: "x"}, Currency: "EUR", Status: PaymentPaid}).WithID("b"),
			`{"id": "b", "type": "purchase", "at": "2026-12-03T18:04:11.123Z", "player": {"id": "069a79f4-44e9-4726-a5be-fca90e38aaf5"},
			  "data": {"provider": "centapp", "transaction": "c1", "line": "a", "product": {"id": "x"}, "gross": 0, "tax": 0, "currency": "EUR", "status": "paid"}}`},
		{"premium purchase", Purchase(p, PurchaseData{Provider: "shop", Transaction: "8812", Line: "0", Product: Product{ID: "pass_s3", Name: "Season 3 pass", Category: "pass"},
			Gross: 1200, Currency: "gems", Premium: true, Code: "pixelwren"}).WithID("q"),
			`{"id": "q", "type": "purchase", "at": "2026-12-03T18:04:11.123Z", "player": {"id": "069a79f4-44e9-4726-a5be-fca90e38aaf5"},
			  "data": {"provider": "shop", "transaction": "8812", "line": "0", "product": {"id": "pass_s3", "name": "Season 3 pass", "category": "pass"},
			           "gross": 1200, "tax": 0, "currency": "gems", "premium": true, "code": "pixelwren"}}`},
		{"purchase status", PurchaseStatus(p, PurchaseStatusData{Provider: "tebex", Transaction: "tbx-81723", Line: "1", Status: PaymentChargeback}).WithID("r"),
			`{"id": "r", "type": "purchase.status", "at": "2026-12-03T18:04:11.123Z", "player": {"id": "069a79f4-44e9-4726-a5be-fca90e38aaf5"},
			  "data": {"provider": "tebex", "transaction": "tbx-81723", "line": "1", "status": "chargeback"}}`},
		{"imported join", ImportedJoin(notch, ImportJoinedData{Host: "pixelwren.lanternfall.example", Auth: AuthAuthenticated, Attribution: PartnerAttribution("pixelwren")}).WithID("i").WithAt(paidAt),
			`{"id": "i", "type": "player.joined", "at": "2025-06-02T15:47:12Z", "player": {"id": "069a79f4-44e9-4726-a5be-fca90e38aaf5", "name": "Notch"},
			  "data": {"host": "pixelwren.lanternfall.example", "auth": "authenticated", "attribution": {"partner": "pixelwren"}}}`},
		{"imported join, nobody", ImportedJoin(p, ImportJoinedData{Attribution: NoAttribution()}).WithID("i"),
			`{"id": "i", "type": "player.joined", "at": "2026-12-03T18:04:11.123Z", "player": {"id": "069a79f4-44e9-4726-a5be-fca90e38aaf5"},
			  "data": {"attribution": {"none": true}}}`},
		{"imported join, a source", ImportedJoin(p, ImportJoinedData{Attribution: SourceAttribution("77e0")}).WithID("i"),
			`{"id": "i", "type": "player.joined", "at": "2026-12-03T18:04:11.123Z", "player": {"id": "069a79f4-44e9-4726-a5be-fca90e38aaf5"},
			  "data": {"attribution": {"source": "77e0"}}}`},
		{"imported playtime", ImportedPlaytime(p, SessionTotalData{TotalActiveSeconds: 271800, Sessions: 112,
			Days: []SessionDay{{Day: "2025-03-14", ActiveSeconds: 3600, Sessions: 2}, {Day: "2025-03-15", ActiveSeconds: 60}}}).WithID("t"),
			`{"id": "t", "type": "player.session", "at": "2026-12-03T18:04:11.123Z", "player": {"id": "069a79f4-44e9-4726-a5be-fca90e38aaf5"},
			  "data": {"total_active_seconds": 271800, "sessions": 112,
			           "days": [{"day": "2025-03-14", "active_seconds": 3600, "sessions": 2}, {"day": "2025-03-15", "active_seconds": 60}]}}`},
	} {
		t.Run(test.name, func(t *testing.T) {
			event, err := c.prepare(test.event)
			if err != nil {
				t.Fatal(err)
			}
			equal(t, "game", event.Game, "lanternfall")
			wire, err := json.Marshal(event)
			if err != nil {
				t.Fatal(err)
			}
			jsonEqual(t, "wire", wire, test.want)

			// What a Store gives back is sent the same
			var back Event
			if err := json.Unmarshal(wire, &back); err != nil {
				t.Fatal(err)
			}
			again, err := json.Marshal(back)
			if err != nil {
				t.Fatal(err)
			}
			jsonEqual(t, "after a store", again, test.want)
		})
	}
}

func TestPreparedEventsDontShareTheCallersData(t *testing.T) {
	c := &Client{now: time.Now}
	data := &MilestoneData{Key: "before"}
	event, err := c.prepare(Event{Type: TypePlayerMilestone, Player: Player{ID: "p"}, Data: data})
	if err != nil {
		t.Fatal(err)
	}
	data.Key = "after"
	jsonEqual(t, "data", event.Data.(json.RawMessage), `{"key": "before"}`)
}
