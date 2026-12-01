package minetric

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strconv"
	"sync"
	"testing"
	"time"
)

// A fake Minetric: every call recorded, each answered by a script.

type call struct {
	Method string
	Path   string // escaped
	Query  string
	Header http.Header
	Body   map[string]any
}

// ids of the events of a call's body.
func (c call) ids() []string {
	var ids []string
	for _, event := range c.Body["events"].([]any) {
		ids = append(ids, event.(map[string]any)["id"].(string))
	}
	return ids
}

func (c call) players() []string {
	var ids []string
	for _, event := range c.Body["events"].([]any) {
		ids = append(ids, event.(map[string]any)["player"].(map[string]any)["id"].(string))
	}
	return ids
}

type reply struct {
	status int
	body   any
	header map[string]string
	// hangup closes the connection without an answer (a network error)
	hangup bool
	// hold waits for the request's context to end (a server that never answers)
	hold bool
}

type fakeMinetric struct {
	t      *testing.T
	server *httptest.Server
	mu     sync.Mutex
	calls  []call
	script func(c call, index int) reply
}

func newFakeMinetric(t *testing.T, script func(c call, index int) reply) *fakeMinetric {
	f := &fakeMinetric{t: t, script: script}
	f.server = httptest.NewServer(http.HandlerFunc(f.handle))
	t.Cleanup(f.server.Close)
	return f
}

func (f *fakeMinetric) handle(w http.ResponseWriter, r *http.Request) {
	raw, _ := io.ReadAll(r.Body)
	c := call{Method: r.Method, Path: r.URL.EscapedPath(), Query: r.URL.RawQuery, Header: r.Header.Clone()}
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &c.Body); err != nil {
			f.t.Errorf("body is not JSON: %v", err)
		}
	}
	f.mu.Lock()
	f.calls = append(f.calls, c)
	index := len(f.calls) - 1
	f.mu.Unlock()

	answer := f.script(c, index)
	if answer.hangup {
		conn, _, err := w.(http.Hijacker).Hijack()
		if err == nil {
			conn.Close()
		}
		return
	}
	if answer.hold {
		<-r.Context().Done()
		return
	}
	for name, value := range answer.header {
		w.Header().Set(name, value)
	}
	if answer.body != nil {
		w.Header().Set("Content-Type", "application/json")
	}
	w.WriteHeader(answer.status)
	if answer.body != nil {
		_ = json.NewEncoder(w).Encode(answer.body)
	}
}

func (f *fakeMinetric) Calls() []call {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]call(nil), f.calls...)
}

// accepted answers a batch as all taken.
func accepted(c call, _ int) reply {
	return reply{status: 202, body: map[string]any{"accepted": len(c.Body["events"].([]any)), "duplicates": 0, "rejected": []any{}}}
}

func apiError(status int, code string, details any) reply {
	body := map[string]any{"code": code, "message": code + " message"}
	if details != nil {
		body["details"] = details
	}
	return reply{status: status, body: map[string]any{"error": body}}
}

// sleeps records the client's waits; none of them is slept.
type sleeps struct {
	mu   sync.Mutex
	list []time.Duration
}

func (s *sleeps) sleep(ctx context.Context, d time.Duration) error {
	s.mu.Lock()
	s.list = append(s.list, d)
	s.mu.Unlock()
	return ctx.Err()
}

func (s *sleeps) get() []time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]time.Duration(nil), s.list...)
}

var testNow = time.Date(2026, 12, 3, 18, 4, 11, 123_456_789, time.UTC)

// newTestClient: game lanternfall, no timer flushes, waits recorded (jitter at its
// top, so a backoff is exactly RetryBase × 2^attempt), a fixed clock.
func newTestClient(t *testing.T, f *fakeMinetric, change func(*Options)) (*Client, *sleeps) {
	t.Helper()
	recorded := &sleeps{}
	opts := Options{
		APIKey:        "mtr_test",
		Game:          "lanternfall",
		BaseURL:       f.server.URL,
		FlushInterval: time.Hour,
		RetryBase:     100 * time.Millisecond,
		MaxRetryDelay: 5 * time.Second,
		sleep:         recorded.sleep,
		random:        func() float64 { return 1 },
		now:           func() time.Time { return testNow },
	}
	if change != nil {
		change(&opts)
	}
	c, err := New(opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = c.Close(ctx)
	})
	return c, recorded
}

func join(n int) Event {
	return Joined(Player{ID: "player-" + strconv.Itoa(n)}, JoinedData{Host: "pixelwren.lanternfall.example", IP: "203.0.113.7", Auth: AuthAuthenticated})
}

func track(t *testing.T, c *Client, event Event) string {
	t.Helper()
	id, err := c.Track(event)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

// memStore is a Store that keeps batches as JSON, as Redis would.
type memStore struct {
	mu      sync.Mutex
	items   []string
	saveErr error
}

func (s *memStore) Save(_ context.Context, batch Batch) error {
	if s.saveErr != nil {
		return s.saveErr
	}
	data, err := json.Marshal(batch)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.items = append(s.items, string(data))
	return nil
}

func (s *memStore) Peek(_ context.Context) (string, *Batch, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.items) == 0 {
		return "", nil, nil
	}
	var batch Batch
	if err := json.Unmarshal([]byte(s.items[0]), &batch); err != nil {
		return "", nil, err
	}
	return s.items[0], &batch, nil
}

func (s *memStore) Remove(_ context.Context, key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, item := range s.items {
		if item == key {
			s.items = append(s.items[:i], s.items[i+1:]...)
			return nil
		}
	}
	return errors.New("not found")
}

func (s *memStore) len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.items)
}

// errorsOf collects what OnError hears.
type errorLog struct {
	mu   sync.Mutex
	list []error
}

func (l *errorLog) add(err error) {
	l.mu.Lock()
	l.list = append(l.list, err)
	l.mu.Unlock()
}

func (l *errorLog) get() []error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]error(nil), l.list...)
}

func equal[T any](t *testing.T, what string, got, want T) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("%s: got %#v, want %#v", what, got, want)
	}
}

// jsonEqual compares two JSON texts as values.
func jsonEqual(t *testing.T, what string, got []byte, want string) {
	t.Helper()
	var a, b any
	if err := json.Unmarshal(got, &a); err != nil {
		t.Fatalf("%s: %v", what, err)
	}
	if err := json.Unmarshal([]byte(want), &b); err != nil {
		t.Fatalf("%s: the expected JSON: %v", what, err)
	}
	if !reflect.DeepEqual(a, b) {
		t.Fatalf("%s:\n got %s\nwant %s", what, got, want)
	}
}
