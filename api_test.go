package minetric

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"
)

const feedJSON = `{
  "game": {"slug": "lanternfall", "hosts": ["lanternfall.example", "lanternfall.example.net"], "partner_hosts": ["lanternfall.example"]},
  "partners": [
    {
      "id": "4b1c2f0e-3a51-4c8e-9a7d-2f0c9e1d5b11",
      "slug": "pixelwren",
      "name": "Pixelwren",
      "hosts": ["pixelwren.lanternfall.example"],
      "code": "pixelwren",
      "welcome": {
        "reward": {"id": "a91f6c3d-8e2b-4f70-b1a4-5c9d0e7f2a63", "name": "Starter crate", "payload": {"items": ["crate_starter"]}},
        "npc": {"name": "Pixelwren", "lines": {"en": [["Hey {player}!"]], "fr": [["Salut {player} !"]]}, "location": {"x": 1}},
        "skin": {"value": "ewog", "signature": "kZ1"}
      },
      "updated_at": "2026-11-20T10:12:00.123456+00:00"
    },
    {"id": "5c", "slug": "nogift", "name": "No gift", "hosts": ["nogift.lanternfall.example"], "code": null, "welcome": null, "updated_at": "2026-11-20T10:12:00+00:00"}
  ],
  "sources": [{"id": "77e0c1a2-5b3d-4e8f-9a10-6b2c3d4e5f60", "name": "Minecraft-MP", "hosts": ["mp.lanternfall.example"]}]
}`

func TestPartnersWithETag(t *testing.T) {
	f := newFakeMinetric(t, func(c call, index int) reply {
		if c.Header.Get("If-None-Match") == `"v1"` {
			return reply{status: 304, header: map[string]string{"ETag": `"v1"`}}
		}
		return reply{status: 200, body: json.RawMessage(feedJSON), header: map[string]string{"ETag": `"v1"`}}
	})
	c, _ := newTestClient(t, f, nil)
	ctx := context.Background()

	first, err := c.Partners(ctx, "", "")
	if err != nil {
		t.Fatal(err)
	}
	equal(t, "not modified", first.NotModified, false)
	equal(t, "etag", first.ETag, `"v1"`)
	feed := first.Feed
	equal(t, "game", feed.Game, FeedGame{Slug: "lanternfall", Hosts: []string{"lanternfall.example", "lanternfall.example.net"}, PartnerHosts: []string{"lanternfall.example"}})
	pixelwren := feed.Partners[0]
	equal(t, "code", pixelwren.Code, "pixelwren")
	equal(t, "reward", pixelwren.Welcome.Reward.Name, "Starter crate")
	jsonEqual(t, "payload", pixelwren.Welcome.Reward.Payload, `{"items": ["crate_starter"]}`)
	equal(t, "npc lines", pixelwren.Welcome.NPC.Lines["fr"], [][]string{{"Salut {player} !"}})
	jsonEqual(t, "npc extra", pixelwren.Welcome.NPC.Extra["location"], `{"x": 1}`)
	equal(t, "skin", *pixelwren.Welcome.Skin, Skin{Value: "ewog", Signature: "kZ1"})
	equal(t, "updated", pixelwren.UpdatedAt.Equal(time.Date(2026, 11, 20, 10, 12, 0, 123456000, time.UTC)), true)
	equal(t, "no code", feed.Partners[1].Code, "")
	equal(t, "no gift", feed.Partners[1].Welcome == nil, true)
	equal(t, "sources", feed.Sources[0].Hosts, []string{"mp.lanternfall.example"})

	second, err := c.Partners(ctx, "", first.ETag)
	if err != nil {
		t.Fatal(err)
	}
	equal(t, "second", *second, PartnersResponse{NotModified: true, ETag: `"v1"`})

	if _, err := c.Partners(ctx, "skyreach", ""); err != nil {
		t.Fatal(err)
	}
	calls := f.Calls()
	equal(t, "path", calls[0].Path, "/v1/partners")
	equal(t, "query", calls[0].Query, "game=lanternfall")
	equal(t, "method", calls[0].Method, "GET")
	equal(t, "no if-none-match", calls[0].Header.Get("If-None-Match"), "")
	equal(t, "if-none-match", calls[1].Header.Get("If-None-Match"), `"v1"`)
	equal(t, "other game", calls[2].Query, "game=skyreach")
}

func TestPartnersErrorsAndRetries(t *testing.T) {
	f := newFakeMinetric(t, func(c call, index int) reply {
		if index == 0 {
			return apiError(503, CodeUnavailable, nil)
		}
		return apiError(403, CodeGameNotAllowed, nil)
	})
	c, waits := newTestClient(t, f, nil)
	_, err := c.Partners(context.Background(), "", "")
	var apiErr *Error
	if !errors.As(err, &apiErr) || apiErr.Code != CodeGameNotAllowed || apiErr.Status != 403 || apiErr.Message != "game_not_allowed message" {
		t.Fatalf("error %v", err)
	}
	equal(t, "calls", len(f.Calls()), 2)
	equal(t, "waits", len(waits.get()), 1)
}

func TestPartnerForHost(t *testing.T) {
	var feed PartnersFeed
	if err := json.Unmarshal([]byte(feedJSON), &feed); err != nil {
		t.Fatal(err)
	}
	feed.Sources = append(feed.Sources, Source{ID: "s", Name: "Taken", Hosts: []string{"taken.lanternfall.example"}})
	feed.Partners = append(feed.Partners, Partner{Slug: "taken", Hosts: []string{"taken.lanternfall.example"}})
	for raw, want := range map[string]string{
		"pixelwren.lanternfall.example":                     "pixelwren",
		"PIXELWREN.Lanternfall.example.:25565":              "pixelwren",
		"pixelwren.lanternfall.example\x00FML3\x00":         "pixelwren",
		"pixelwren.lanternfall.example///203.0.113.7:25565": "pixelwren",
		"nogift.lanternfall.example":                        "nogift",
		"lanternfall.example":                               "",
		"mp.lanternfall.example":                            "",
		"taken.lanternfall.example":                         "",
		"":                                                  "",
	} {
		got := ""
		if partner := feed.PartnerForHost(raw); partner != nil {
			got = partner.Slug
		}
		equal(t, raw, got, want)
	}
}

func TestNormalizeHost(t *testing.T) {
	for raw, want := range map[string]string{
		"Play.Example.com":                    "play.example.com",
		" play.example.com:25565 ":            "play.example.com",
		"play.example.com:":                   "play.example.com",
		"play.example.com...":                 "play.example.com",
		"play.example.com\x00203.0.113.7\x00": "play.example.com",
		"play.example.com///1.2.3.4:5///x":    "play.example.com",
		"203.0.113.7:25565":                   "203.0.113.7",
		"[2001:DB8::1]:25565":                 "2001:db8::1",
		"2001:db8::1":                         "2001:db8::1",
		"[203.0.113.7]":                       "",
		"play.example.com:port":               "",
		"bad host.com":                        "",
		"-bad.com":                            "",
		"bücher.de":                           "",
		"\x00FML\x00":                         "",
	} {
		equal(t, raw, NormalizeHost(raw), want)
	}
}

func TestPlayer(t *testing.T) {
	f := newFakeMinetric(t, func(c call, index int) reply {
		if index == 0 {
			return reply{status: 200, header: map[string]string{"ETag": `"p"`}, body: json.RawMessage(`{
				"id": "a b", "first_seen_at": "2026-12-03T18:04:11+00:00",
				"source": {"kind": "partner", "id": "77e0", "partner": "pixelwren"},
				"qualification": "pending",
				"welcome": {"partner": "pixelwren", "reward_id": "a91f", "claimed": false}}`)}
		}
		return apiError(404, CodeUnknownPlayer, nil)
	})
	c, _ := newTestClient(t, f, nil)
	state, err := c.Player(context.Background(), "", "a b")
	if err != nil {
		t.Fatal(err)
	}
	equal(t, "source", *state.Source, PlayerSource{Kind: "partner", ID: "77e0", Partner: "pixelwren"})
	equal(t, "qualification", state.Qualification, QualificationPending)
	equal(t, "welcome", *state.Welcome, PlayerWelcome{Partner: "pixelwren", RewardID: "a91f", Claimed: false})
	equal(t, "first seen", state.FirstSeenAt.Equal(time.Date(2026, 12, 3, 18, 4, 11, 0, time.UTC)), true)
	equal(t, "path", f.Calls()[0].Path, "/v1/players/a%20b")
	equal(t, "query", f.Calls()[0].Query, "game=lanternfall")

	_, err = c.Player(context.Background(), "skyreach", "ghost/1")
	var apiErr *Error
	if !errors.As(err, &apiErr) || apiErr.Code != CodeUnknownPlayer || apiErr.Status != 404 || apiErr.Retryable() {
		t.Fatalf("error %v", err)
	}
	equal(t, "escaped slash", f.Calls()[1].Path, "/v1/players/ghost%2F1")
}

func TestClaimStatuses(t *testing.T) {
	replies := []reply{
		{status: 429, header: map[string]string{"Retry-After": "1"}},
		{status: 200, body: json.RawMessage(`{"partner": "pixelwren", "reward": {"id": "r1", "name": "Starter crate", "payload": {"items": ["crate_starter"]}}}`)},
		apiError(409, CodeAlreadyClaimed, map[string]any{"partner": "pixelwren"}),
		apiError(404, CodeNoWelcome, nil),
		apiError(404, CodeUnknownPlayer, nil),
		apiError(503, CodeUnavailable, nil),
		{hangup: true},
		apiError(400, CodeInvalidRequest, []any{map[string]any{"path": "player", "message": "Required"}}),
	}
	f := newFakeMinetric(t, func(c call, index int) reply { return replies[index] })
	c, waits := newTestClient(t, f, nil)
	ctx := context.Background()

	claimed, err := c.Claim(ctx, "", "p1")
	if err != nil {
		t.Fatal(err)
	}
	equal(t, "claimed", claimed.Status, ClaimClaimed)
	equal(t, "partner", claimed.Partner, "pixelwren")
	equal(t, "reward", claimed.Reward.ID, "r1")
	jsonEqual(t, "payload", claimed.Reward.Payload, `{"items": ["crate_starter"]}`)
	equal(t, "rate limit wait", waits.get(), []time.Duration{time.Second})
	jsonEqual(t, "body", mustJSON(t, f.Calls()[1].Body), `{"game": "lanternfall", "player": "p1"}`)

	again, err := c.Claim(ctx, "", "p1")
	if err != nil {
		t.Fatal(err)
	}
	equal(t, "already", *again, ClaimResult{Status: ClaimAlreadyClaimed, Partner: "pixelwren"})

	none, err := c.Claim(ctx, "skyreach", "p2")
	if err != nil {
		t.Fatal(err)
	}
	equal(t, "no welcome", *none, ClaimResult{Status: ClaimNoWelcome})
	equal(t, "other game", f.Calls()[3].Body["game"], any("skyreach"))

	unknown, err := c.Claim(ctx, "", "ghost")
	if err != nil {
		t.Fatal(err)
	}
	equal(t, "unknown", *unknown, ClaimResult{Status: ClaimUnknownPlayer})

	// Neither a 5xx nor a lost connection is retried: the claim may have gone through
	_, err = c.Claim(ctx, "", "p3")
	equal(t, "503", ErrorCode(err), CodeUnavailable)
	_, err = c.Claim(ctx, "", "p3")
	equal(t, "network", ErrorCode(err), CodeNetwork)
	_, err = c.Claim(ctx, "", "")
	var apiErr *Error
	if !errors.As(err, &apiErr) || apiErr.Code != CodeInvalidRequest {
		t.Fatalf("error %v", err)
	}
	jsonEqual(t, "details", apiErr.Details, `[{"path": "player", "message": "Required"}]`)
	equal(t, "calls", len(f.Calls()), 8)
	equal(t, "waits", len(waits.get()), 1)
}

func TestImportSendsBatchesPerGame(t *testing.T) {
	f := newFakeMinetric(t, accepted)
	c, _ := newTestClient(t, f, func(o *Options) { o.BatchSize = 2 })
	var events []Event
	for n := range 3 {
		events = append(events, ImportedJoin(Player{ID: "h" + string(rune('0'+n))}, ImportJoinedData{Host: "lanternfall.example"}).WithID("join-h"+string(rune('0'+n))))
	}
	for n := range 2 {
		events = append(events, ImportedPlaytime(Player{ID: "m" + string(rune('0'+n))}, SessionTotalData{TotalActiveSeconds: 60}).WithGame("skyreach"))
	}
	result, err := c.Import(context.Background(), events)
	if err != nil {
		t.Fatal(err)
	}
	equal(t, "accepted", result.Accepted, 5)
	calls := f.Calls()
	var paths, games []any
	var players [][]string
	for _, call := range calls {
		paths = append(paths, call.Path)
		games = append(games, call.Body["game"])
		players = append(players, call.players())
	}
	equal(t, "paths", paths, []any{"/v1/import", "/v1/import", "/v1/import"})
	equal(t, "games", games, []any{"lanternfall", "lanternfall", "skyreach"})
	equal(t, "players", players, [][]string{{"h0", "h1"}, {"h2"}, {"m0", "m1"}})
	equal(t, "own ids", calls[0].ids(), []string{"join-h0", "join-h1"})
	equal(t, "queue untouched", c.Pending(), 0)
}

func TestImportStopsAtAFailure(t *testing.T) {
	f := newFakeMinetric(t, func(c call, index int) reply {
		if index == 1 {
			return apiError(400, CodeInvalidRequest, nil)
		}
		return accepted(c, index)
	})
	c, _ := newTestClient(t, f, func(o *Options) { o.BatchSize = 2 })
	events := make([]Event, 5)
	for n := range events {
		events[n] = Milestone(Player{ID: "p"}, "k")
	}
	result, err := c.Import(context.Background(), events)
	equal(t, "code", ErrorCode(err), CodeInvalidRequest)
	equal(t, "accepted", result.Accepted, 2)
	equal(t, "failed", result.Failed, 3)
	equal(t, "calls", len(f.Calls()), 2)

	if _, err := c.Import(context.Background(), []Event{{Type: TypePurchase}}); err == nil {
		t.Fatal("an event without a player imported")
	}
}

func TestUserAgentAndBaseURL(t *testing.T) {
	f := newFakeMinetric(t, func(call, int) reply { return reply{status: 200, body: json.RawMessage(feedJSON)} })
	c, _ := newTestClient(t, f, func(o *Options) {
		o.UserAgent = "lanternfall-api/1.4"
		o.BaseURL = f.server.URL + "/"
	})
	if _, err := c.Partners(context.Background(), "", ""); err != nil {
		t.Fatal(err)
	}
	equal(t, "user agent", f.Calls()[0].Header.Get("User-Agent"), "lanternfall-api/1.4 minetric-go/"+Version)
	equal(t, "path", f.Calls()[0].Path, "/v1/partners")

	if _, err := New(Options{}); err == nil {
		t.Fatal("no key taken")
	}
	if _, err := New(Options{APIKey: "mtr_x", BaseURL: "minetric.com"}); err == nil {
		t.Fatal("a base URL without a scheme taken")
	}
}

func TestErrorWithoutTheAPIsBody(t *testing.T) {
	f := newFakeMinetric(t, func(call, int) reply { return reply{status: 418} })
	c, _ := newTestClient(t, f, nil)
	_, err := c.Player(context.Background(), "", "p")
	var apiErr *Error
	if !errors.As(err, &apiErr) || apiErr.Code != CodeHTTPError || apiErr.Status != 418 {
		t.Fatalf("error %v", err)
	}
	equal(t, "message", err.Error(), "minetric: Minetric answered 418 (418 http_error)")
}
