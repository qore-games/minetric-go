// Package minetric is the Go client of Minetric's public API (docs/api.md in the
// app, https://minetric.com/docs): the partners feed, events sent in the
// background in batches, players, welcome gift claims and the import of
// history. Standard library only.
//
// A Client queues events in memory and one goroutine sends them in batches of
// up to 500, retrying with backoff and keeping each event's id, so a retried
// batch never counts twice. Track never waits for Minetric: an outage only
// delays events, and a Store keeps what could not be delivered (across
// restarts too) instead of dropping it. Call Close before the process exits.
//
// API keys are server secrets: never ship one in a game client.
package minetric

import (
	"context"
	"errors"
	"math/rand/v2"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

// Version of this client, sent in the User-Agent.
const Version = "0.1.0"

// DefaultBaseURL is where the API lives.
const DefaultBaseURL = "https://minetric.com"

// MaxBatch is the most events one call of /v1/events or /v1/import takes.
const MaxBatch = 500

// Options configure a Client. Zero values take the defaults given.
type Options struct {
	// APIKey is "mtr_…", from Settings > API keys. Required.
	APIKey string
	// Game is the default game's slug, used when a call or an event names
	// none; leave it empty when the key is limited to one game.
	Game string
	// BaseURL defaults to https://minetric.com.
	BaseURL string
	// HTTPClient defaults to a client on http.DefaultTransport. Each attempt
	// is also bounded by RequestTimeout.
	HTTPClient *http.Client
	// UserAgent is put before "minetric-go/<version>" ("lanternfall-api/1.4").
	UserAgent string

	// BatchSize is the events per call, MaxBatch at most (the default).
	BatchSize int
	// FlushInterval is how often queued events (and stored batches) are sent.
	// Default 2 s.
	FlushInterval time.Duration
	// MaxQueue is the events kept in memory; past it the oldest are dropped
	// (OnError, code queue_full). Default 50,000.
	MaxQueue int
	// MaxRetries is the retries of a call on network errors, 429 and 5xx.
	// Default 5; negative for none.
	MaxRetries int
	// RetryBase is the first retry's delay, doubled each time, with jitter.
	// Default 500 ms.
	RetryBase time.Duration
	// MaxRetryDelay caps the wait between retries, Retry-After included.
	// Default 30 s.
	MaxRetryDelay time.Duration
	// RequestTimeout bounds each attempt. Default 15 s; negative for none.
	RequestTimeout time.Duration

	// Store keeps batches Minetric could not take, instead of holding them in
	// memory (and losing them on exit). Optional; see Store.
	Store Store
	// OnError hears what the queue meets on its own: a batch kept for later
	// (*Error), events given up (*DroppedError), a Store failing. Called from
	// the client's goroutine, and from Track when the queue is full: keep it
	// quick, and never call Flush or Close from it.
	OnError func(error)
	// OnRejected hears the events Minetric refused one by one (they are never
	// sent again): invalid_event, unknown_type, invalid_data.
	OnRejected func([]Rejected)

	// For tests: how the client waits, its jitter in [0, 1), its clock, and
	// how often it looks at a Store it found empty (storeRecheck).
	sleep        func(context.Context, time.Duration) error
	random       func() float64
	now          func() time.Time
	storeRecheck time.Duration
}

// Client talks to Minetric. Safe for concurrent use; make one per process (it
// may serve several games) and Close it before exiting.
type Client struct {
	apiKey         string
	game           string
	baseURL        string
	userAgent      string
	http           *http.Client
	batchSize      int
	flushInterval  time.Duration
	maxQueue       int
	maxRetries     int
	retryBase      time.Duration
	maxRetryDelay  time.Duration
	requestTimeout time.Duration
	store          Store
	onError        func(error)
	onRejected     func([]Rejected)
	sleep          func(context.Context, time.Duration) error
	random         func() float64
	now            func() time.Time

	mu     sync.Mutex
	queue  []Event
	closed bool

	// Only the loop's goroutine reads and writes them: the Store may hold
	// batches; once found empty, it is looked at again every storeRecheck
	// timer ticks (other processes sharing it may have stored some)
	storeMayHold bool
	storeRecheck int
	storeIdle    int

	kick     chan struct{}
	calls    chan *flushCall
	done     chan struct{}
	bgCtx    context.Context
	cancelBg context.CancelFunc
}

// New makes a Client and starts its background flusher.
func New(opts Options) (*Client, error) {
	if opts.APIKey == "" {
		return nil, errors.New("minetric: APIKey is required")
	}
	base := strings.TrimRight(opts.BaseURL, "/")
	if base == "" {
		base = DefaultBaseURL
	}
	if parsed, err := url.Parse(base); err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
		return nil, errors.New("minetric: BaseURL must be an http(s) URL")
	}
	c := &Client{
		apiKey:         opts.APIKey,
		game:           opts.Game,
		baseURL:        base,
		userAgent:      strings.TrimSpace(opts.UserAgent + " minetric-go/" + Version),
		http:           opts.HTTPClient,
		batchSize:      orDefault(opts.BatchSize, MaxBatch),
		flushInterval:  orDefault(opts.FlushInterval, 2*time.Second),
		maxQueue:       orDefault(opts.MaxQueue, 50_000),
		maxRetries:     orDefault(opts.MaxRetries, 5),
		retryBase:      orDefault(opts.RetryBase, 500*time.Millisecond),
		maxRetryDelay:  orDefault(opts.MaxRetryDelay, 30*time.Second),
		requestTimeout: orDefault(opts.RequestTimeout, 15*time.Second),
		store:          opts.Store,
		onError:        opts.OnError,
		onRejected:     opts.OnRejected,
		sleep:          opts.sleep,
		random:         opts.random,
		now:            opts.now,
		storeMayHold:   opts.Store != nil,
		kick:           make(chan struct{}, 1),
		calls:          make(chan *flushCall),
		done:           make(chan struct{}),
	}
	c.batchSize = min(max(c.batchSize, 1), MaxBatch)
	c.maxQueue = max(c.maxQueue, 1)
	c.maxRetries = max(c.maxRetries, 0)
	if c.flushInterval < 0 {
		c.flushInterval = 2 * time.Second
	}
	c.storeRecheck = max(int(orDefault(opts.storeRecheck, storeRecheck)/c.flushInterval), 1)
	if c.http == nil {
		c.http = &http.Client{}
	}
	if c.sleep == nil {
		c.sleep = sleepContext
	}
	if c.random == nil {
		c.random = rand.Float64
	}
	if c.now == nil {
		c.now = time.Now
	}
	c.bgCtx, c.cancelBg = context.WithCancel(context.Background())
	go c.run()
	return c, nil
}

func orDefault[T int | time.Duration](value, fallback T) T {
	if value == 0 {
		return fallback
	}
	return value
}

// gameOr is the game a call is about: its own, else the client's.
func (c *Client) gameOr(game string) string {
	if game != "" {
		return game
	}
	return c.game
}

// report hands an error to OnError; a panic there is the caller's, not the queue's.
func (c *Client) report(err error) {
	if c.onError == nil || err == nil {
		return
	}
	defer func() { _ = recover() }()
	c.onError(err)
}

func (c *Client) reportRejected(rejected []Rejected) {
	if c.onRejected == nil || len(rejected) == 0 {
		return
	}
	defer func() { _ = recover() }()
	c.onRejected(rejected)
}

func sleepContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
