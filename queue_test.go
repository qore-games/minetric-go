package minetric

import (
	"context"
	"encoding/json"
	"errors"
	"regexp"
	"sync/atomic"
	"testing"
	"time"
)

func TestTrackSendsBatchesOfAtMost500(t *testing.T) {
	// The first batch waits until every event is queued, so the batches are known
	release := make(chan struct{})
	f := newFakeMinetric(t, func(c call, index int) reply {
		if index == 0 {
			<-release
		}
		return accepted(c, index)
	})
	c, _ := newTestClient(t, f, nil)
	for n := range 1200 {
		track(t, c, join(n))
	}
	close(release)
	if _, err := c.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	calls := f.Calls()
	var sizes []int
	seen := map[string]bool{}
	for _, call := range calls {
		sizes = append(sizes, len(call.ids()))
		for _, id := range call.ids() {
			seen[id] = true
		}
	}
	equal(t, "batch sizes", sizes, []int{500, 500, 200})
	equal(t, "distinct ids", len(seen), 1200)
	equal(t, "pending", c.Pending(), 0)

	first := calls[0]
	equal(t, "method", first.Method, "POST")
	equal(t, "path", first.Path, "/v1/events")
	equal(t, "authorization", first.Header.Get("Authorization"), "Bearer mtr_test")
	equal(t, "content type", first.Header.Get("Content-Type"), "application/json")
	equal(t, "user agent", first.Header.Get("User-Agent"), "minetric-go/"+Version)
	equal(t, "game", first.Body["game"], any("lanternfall"))
	event := first.Body["events"].([]any)[0].(map[string]any)
	equal(t, "at", event["at"], any("2026-12-03T18:04:11.123Z"))
	if !regexp.MustCompile(`^evt_[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`).MatchString(event["id"].(string)) {
		t.Fatalf("id %q", event["id"])
	}
}

func TestBatchesAreOfOneGame(t *testing.T) {
	f := newFakeMinetric(t, accepted)
	c, _ := newTestClient(t, f, nil)
	track(t, c, join(1))
	track(t, c, join(2).WithGame("skyreach"))
	track(t, c, join(3))
	track(t, c, join(4).WithGame("skyreach"))
	if _, err := c.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	calls := f.Calls()
	equal(t, "calls", len(calls), 2)
	equal(t, "first game", calls[0].Body["game"], any("lanternfall"))
	equal(t, "first players", calls[0].players(), []string{"player-1", "player-3"})
	equal(t, "second game", calls[1].Body["game"], any("skyreach"))
	equal(t, "second players", calls[1].players(), []string{"player-2", "player-4"})
}

func TestNoGameLeavesItOut(t *testing.T) {
	f := newFakeMinetric(t, accepted)
	c, _ := newTestClient(t, f, func(o *Options) { o.Game = "" })
	track(t, c, join(1))
	if _, err := c.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, ok := f.Calls()[0].Body["game"]; ok {
		t.Fatal("game sent for a key limited to one game")
	}
}

func TestRetriesKeepIDsAndBackOff(t *testing.T) {
	f := newFakeMinetric(t, func(c call, index int) reply {
		switch index {
		case 0:
			return reply{hangup: true}
		case 1:
			return apiError(503, CodeUnavailable, nil)
		case 2:
			return reply{status: 429, header: map[string]string{"Retry-After": "2"}}
		}
		return accepted(c, index)
	})
	c, waits := newTestClient(t, f, nil)
	id := track(t, c, join(1))
	track(t, c, join(2).WithID("my-own-id").WithAt(time.Date(2026, 12, 3, 19, 0, 0, 0, time.FixedZone("CET", 3600))))
	result, err := c.Flush(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	calls := f.Calls()
	equal(t, "calls", len(calls), 4)
	for i, call := range calls {
		equal(t, "ids of call "+string(rune('0'+i)), call.ids(), []string{id, "my-own-id"})
	}
	equal(t, "own time", calls[0].Body["events"].([]any)[1].(map[string]any)["at"], any("2026-12-03T18:00:00Z"))
	// Backoff 100 ms, then 200 ms, then the answer's Retry-After
	equal(t, "waits", waits.get(), []time.Duration{100 * time.Millisecond, 200 * time.Millisecond, 2 * time.Second})
	equal(t, "accepted", result.Accepted, 2)
	equal(t, "failed", result.Failed, 0)
}

func TestBackoffIsCapped(t *testing.T) {
	f := newFakeMinetric(t, func(c call, index int) reply {
		if index == 0 {
			return reply{status: 429, header: map[string]string{"Retry-After": "120"}}
		}
		return apiError(500, CodeUnavailable, nil)
	})
	c, waits := newTestClient(t, f, func(o *Options) { o.MaxRetries = 8 })
	track(t, c, join(1))
	_, err := c.Flush(context.Background())
	if ErrorCode(err) != CodeUnavailable {
		t.Fatalf("error %v", err)
	}
	equal(t, "calls", len(f.Calls()), 9)
	equal(t, "waits", waits.get(), []time.Duration{
		5 * time.Second, // Retry-After 120 s, capped
		200 * time.Millisecond, 400 * time.Millisecond, 800 * time.Millisecond, 1600 * time.Millisecond,
		3200 * time.Millisecond, 5 * time.Second, 5 * time.Second,
	})
}

func TestJitterTakesTheUpperHalf(t *testing.T) {
	c := &Client{retryBase: time.Second, maxRetryDelay: time.Minute, random: func() float64 { return 0 }}
	equal(t, "lowest", c.backoff(2), 2*time.Second)
	c.random = func() float64 { return 0.5 }
	equal(t, "middle", c.backoff(2), 3*time.Second)
}

func TestFailedBatchWaitsForTheNextFlush(t *testing.T) {
	var down atomic.Bool
	down.Store(true)
	f := newFakeMinetric(t, func(c call, index int) reply {
		if down.Load() {
			return apiError(503, CodeUnavailable, nil)
		}
		return accepted(c, index)
	})
	var heard errorLog
	c, _ := newTestClient(t, f, func(o *Options) {
		o.MaxRetries = 2
		o.OnError = heard.add
	})
	track(t, c, join(1))
	first, err := c.Flush(context.Background())
	var apiErr *Error
	if !errors.As(err, &apiErr) || apiErr.Code != CodeUnavailable || apiErr.Status != 503 || !apiErr.Retryable() {
		t.Fatalf("error %v", err)
	}
	equal(t, "calls", len(f.Calls()), 3)
	equal(t, "failed", first.Failed, 1)
	equal(t, "pending", c.Pending(), 1)
	equal(t, "reported", ErrorCode(heard.get()[0]), CodeUnavailable)

	down.Store(false)
	second, err := c.Close(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	calls := f.Calls()
	equal(t, "accepted", second.Accepted, 1)
	equal(t, "same id", calls[3].ids(), calls[0].ids())
	equal(t, "pending", c.Pending(), 0)
}

func TestRefusedBatchIsDroppedAndRejectedEventsReported(t *testing.T) {
	f := newFakeMinetric(t, func(c call, index int) reply {
		if index == 0 {
			return apiError(401, CodeInvalidAPIKey, nil)
		}
		return reply{status: 202, body: map[string]any{"accepted": 1, "duplicates": 0, "rejected": []any{
			map[string]any{"index": 1, "error": map[string]any{"code": "invalid_data", "message": "data.ip: not an IP address", "details": []any{map[string]any{"path": "data.ip", "message": "not an IP address"}}}},
		}}}
	})
	var heard errorLog
	var rejected []Rejected
	c, _ := newTestClient(t, f, func(o *Options) {
		o.OnError = heard.add
		o.OnRejected = func(items []Rejected) { rejected = append(rejected, items...) }
	})
	track(t, c, join(1))
	first, err := c.Flush(context.Background())
	equal(t, "code", ErrorCode(err), CodeInvalidAPIKey)
	equal(t, "failed", first.Failed, 1)
	equal(t, "pending", c.Pending(), 0)
	var dropped *DroppedError
	if !errors.As(heard.get()[0], &dropped) || len(dropped.Events) != 1 || dropped.Err.Code != CodeInvalidAPIKey || dropped.Err.Retryable() {
		t.Fatalf("reported %v", heard.get())
	}
	equal(t, "dropped event's game", dropped.Events[0].Game, "lanternfall")

	track(t, c, join(2))
	bad := join(3)
	bad.Data = JoinedData{Host: "pixelwren.lanternfall.example", IP: "nope"}
	badID := track(t, c, bad)
	second, err := c.Flush(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	equal(t, "accepted", second.Accepted, 1)
	equal(t, "rejected", len(second.Rejected), 1)
	equal(t, "rejected id", second.Rejected[0].Event.ID, badID)
	equal(t, "rejected error", second.Rejected[0].Error, EventError{Code: CodeInvalidData, Message: "data.ip: not an IP address", Details: []FieldError{{Path: "data.ip", Message: "not an IP address"}}})
	equal(t, "heard", len(rejected), 1)
	equal(t, "heard id", rejected[0].Event.ID, badID)
}

func TestFullQueueDropsTheOldest(t *testing.T) {
	f := newFakeMinetric(t, accepted)
	var heard errorLog
	c, _ := newTestClient(t, f, func(o *Options) {
		o.MaxQueue = 3
		o.OnError = heard.add
	})
	for n := range 5 {
		track(t, c, join(n))
	}
	if _, err := c.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	equal(t, "sent", f.Calls()[0].players(), []string{"player-2", "player-3", "player-4"})
	var droppedPlayers []string
	for _, err := range heard.get() {
		var dropped *DroppedError
		if !errors.As(err, &dropped) || dropped.Err.Code != CodeQueueFull {
			t.Fatalf("reported %v", err)
		}
		for _, event := range dropped.Events {
			droppedPlayers = append(droppedPlayers, event.Player.ID)
		}
	}
	equal(t, "dropped", droppedPlayers, []string{"player-0", "player-1"})
}

func TestTimerFlushes(t *testing.T) {
	got := make(chan call, 1)
	f := newFakeMinetric(t, func(c call, index int) reply {
		got <- c
		return accepted(c, index)
	})
	c, _ := newTestClient(t, f, func(o *Options) { o.FlushInterval = 20 * time.Millisecond })
	id := track(t, c, join(1))
	select {
	case c := <-got:
		equal(t, "ids", c.ids(), []string{id})
	case <-time.After(5 * time.Second):
		t.Fatal("not sent by the timer")
	}
}

func TestTrackRefusals(t *testing.T) {
	f := newFakeMinetric(t, accepted)
	c, _ := newTestClient(t, f, nil)
	if _, err := c.Track(Event{Player: Player{ID: "p"}, Data: MilestoneData{Key: "k"}}); err == nil {
		t.Fatal("no type taken")
	}
	if _, err := c.Track(Milestone(Player{}, "k")); err == nil {
		t.Fatal("no player taken")
	}
	if _, err := c.Track(Event{Type: TypePlayerMilestone, Player: Player{ID: "p"}}); err == nil {
		t.Fatal("no data taken")
	}
	if _, err := c.Track(Event{Type: TypePlayerMilestone, Player: Player{ID: "p"}, Data: json.RawMessage(`{"key":`)}); err == nil {
		t.Fatal("broken JSON taken")
	}
	if _, err := c.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Track(join(1)); !errors.Is(err, ErrClosed) {
		t.Fatalf("after close: %v", err)
	}
	if _, err := c.Flush(context.Background()); !errors.Is(err, ErrClosed) {
		t.Fatalf("flush after close: %v", err)
	}
	if _, err := c.Close(context.Background()); !errors.Is(err, ErrClosed) {
		t.Fatalf("close twice: %v", err)
	}
	equal(t, "calls", len(f.Calls()), 0)
}

// ---- the Store ----------------------------------------------------------------

func TestStoreKeepsWhatMinetricCannotTake(t *testing.T) {
	var down atomic.Bool
	down.Store(true)
	f := newFakeMinetric(t, func(c call, index int) reply {
		if down.Load() {
			return apiError(503, CodeUnavailable, nil)
		}
		return accepted(c, index)
	})
	store := &memStore{}
	c, _ := newTestClient(t, f, func(o *Options) {
		o.MaxRetries = 1
		o.Store = store
	})
	a := track(t, c, join(1))
	b := track(t, c, join(2).WithGame("skyreach"))
	cc := track(t, c, join(3))

	// The first batch fails: it and the rest of the queue go to the store
	first, err := c.Flush(context.Background())
	equal(t, "code", ErrorCode(err), CodeUnavailable)
	equal(t, "failed", first.Failed, 2)
	equal(t, "stored", first.Stored, 3)
	equal(t, "pending", c.Pending(), 0)
	equal(t, "store", store.len(), 2)

	// Still down: the store's oldest is tried first, newer events join it
	d := track(t, c, join(4))
	second, _ := c.Flush(context.Background())
	equal(t, "stored again", second.Stored, 1)
	equal(t, "store", store.len(), 3)
	equal(t, "calls while down", len(f.Calls()), 4)

	down.Store(false)
	e := track(t, c, join(5))
	third, err := c.Flush(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	equal(t, "accepted", third.Accepted, 5)
	equal(t, "store", store.len(), 0)
	var sent [][]string
	var games []any
	for _, call := range f.Calls()[4:] {
		sent = append(sent, call.ids())
		games = append(games, call.Body["game"])
	}
	// Oldest first, same ids, each batch with its game
	equal(t, "sent", sent, [][]string{{a, cc}, {b}, {d}, {e}})
	equal(t, "games", games, []any{"lanternfall", "skyreach", "lanternfall", "lanternfall"})
}

func TestStoredBatchesGoAtStart(t *testing.T) {
	got := make(chan call, 2)
	f := newFakeMinetric(t, func(c call, index int) reply {
		got <- c
		return accepted(c, index)
	})
	store := &memStore{}
	previous := Batch{Game: "skyreach", Events: []Event{{
		ID: "from-last-run", Type: TypePlayerMilestone, At: testNow, Player: Player{ID: "p"},
		Data: json.RawMessage(`{"key":"tutorial_done"}`),
	}}}
	if err := store.Save(context.Background(), previous); err != nil {
		t.Fatal(err)
	}
	_, _ = newTestClient(t, f, func(o *Options) {
		o.FlushInterval = 20 * time.Millisecond
		o.Store = store
	})
	select {
	case c := <-got:
		equal(t, "ids", c.ids(), []string{"from-last-run"})
		equal(t, "game", c.Body["game"], any("skyreach"))
		jsonEqual(t, "data", mustJSON(t, c.Body["events"].([]any)[0].(map[string]any)["data"]), `{"key":"tutorial_done"}`)
	case <-time.After(5 * time.Second):
		t.Fatal("the stored batch was not sent")
	}
	deadline := time.Now().Add(5 * time.Second)
	for store.len() > 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	equal(t, "store", store.len(), 0)
}

func TestBatchesAnotherProcessStoredGo(t *testing.T) {
	got := make(chan call, 2)
	f := newFakeMinetric(t, func(c call, index int) reply {
		got <- c
		return accepted(c, index)
	})
	store := &memStore{}
	_, _ = newTestClient(t, f, func(o *Options) {
		o.FlushInterval = 10 * time.Millisecond
		o.Store = store
		o.storeRecheck = 50 * time.Millisecond
	})
	// The client finds the store empty, then a process sharing it stores a batch on its way out
	time.Sleep(40 * time.Millisecond)
	other := Batch{Game: "lanternfall", Events: []Event{{
		ID: "from-another-process", Type: TypePlayerMilestone, At: testNow, Player: Player{ID: "p"},
		Data: json.RawMessage(`{"key":"tutorial_done"}`),
	}}}
	if err := store.Save(context.Background(), other); err != nil {
		t.Fatal(err)
	}
	select {
	case c := <-got:
		equal(t, "ids", c.ids(), []string{"from-another-process"})
	case <-time.After(5 * time.Second):
		t.Fatal("the batch another process stored was not sent")
	}
}

func TestCloseStoresWhatItCannotSend(t *testing.T) {
	// Minetric never answers: Close's context ends, the events go to the store
	f := newFakeMinetric(t, func(call, int) reply { return reply{hold: true} })
	store := &memStore{}
	c, _ := newTestClient(t, f, func(o *Options) { o.Store = store })
	id := track(t, c, join(1))
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	result, err := c.Close(ctx)
	if time.Since(start) > 3*time.Second {
		t.Fatalf("Close took %v", time.Since(start))
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("error %v", err)
	}
	equal(t, "stored", result.Stored, 1)
	_, batch, _ := store.Peek(context.Background())
	equal(t, "stored id", batch.Events[0].ID, id)
	equal(t, "stored game", batch.Game, "lanternfall")
}

func TestCloseWithoutStoreReportsTheLostEvents(t *testing.T) {
	f := newFakeMinetric(t, func(call, int) reply { return apiError(503, CodeUnavailable, nil) })
	var heard errorLog
	c, _ := newTestClient(t, f, func(o *Options) {
		o.MaxRetries = 1
		o.OnError = heard.add
	})
	id := track(t, c, join(1))
	_, err := c.Close(context.Background())
	var dropped *DroppedError
	if !errors.As(err, &dropped) || len(dropped.Events) != 1 || dropped.Events[0].ID != id || dropped.Err.Code != CodeUnavailable {
		t.Fatalf("error %v", err)
	}
	all := heard.get()
	if !errors.As(all[len(all)-1], &dropped) {
		t.Fatalf("reported %v", all)
	}
}

func TestStoreThatFailsKeepsEventsInMemory(t *testing.T) {
	f := newFakeMinetric(t, func(call, int) reply { return apiError(503, CodeUnavailable, nil) })
	var heard errorLog
	store := &memStore{saveErr: errors.New("redis down")}
	c, _ := newTestClient(t, f, func(o *Options) {
		o.MaxRetries = 1
		o.Store = store
		o.OnError = heard.add
	})
	track(t, c, join(1))
	track(t, c, join(2))
	result, _ := c.Flush(context.Background())
	equal(t, "stored", result.Stored, 0)
	equal(t, "pending", c.Pending(), 2)
	all := heard.get()
	if len(all) != 2 || ErrorCode(all[0]) != CodeUnavailable || !errors.Is(all[1], store.saveErr) {
		t.Fatalf("reported %v", all)
	}
}

func mustJSON(t *testing.T, v any) []byte {
	t.Helper()
	data, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return data
}
