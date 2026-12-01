package minetric

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"time"
)

// How long Close (or a flush whose context ended) may still take to put
// undelivered events in the Store.
const storeGrace = 5 * time.Second

// How often a client looks again at a Store it found empty: other processes
// sharing it may have stored batches (one that stopped during an outage).
const storeRecheck = time.Minute

// Batch is one call's body: a game's events (at most MaxBatch). It is what a
// Store keeps, as JSON.
type Batch struct {
	Game   string  `json:"game,omitempty"`
	Events []Event `json:"events"`
}

// Store keeps the batches Minetric could not take, so they outlive an outage
// and the process (a Redis list, for one: README). With one, a batch
// whose retries all failed goes to the store with everything else queued,
// instead of waiting in memory; the client sends stored batches first, oldest
// first, at each flush and at start, until the store is empty, and looks at
// it again every minute once it found it empty (batches another process
// stored, one that stopped during an outage).
//
// Delivery is at least once: a batch is removed after Minetric answered it, so
// a crash in between sends it again, which costs nothing (event ids). The
// methods are called from the client's goroutine, one at a time; several
// processes may share one store.
//
// Stored joins carry players' raw IP addresses: keep the store private and
// give it an expiry (Minetric takes events of any age).
type Store interface {
	// Save keeps a batch at the end.
	Save(ctx context.Context, batch Batch) error
	// Peek returns the oldest batch without removing it, and a key Remove
	// takes; a nil batch when the store is empty.
	Peek(ctx context.Context) (key string, batch *Batch, err error)
	// Remove deletes the batch Peek returned with this key.
	Remove(ctx context.Context, key string) error
}

// FlushResult is what a flush (or an Import) sent.
type FlushResult struct {
	Accepted int
	// Duplicates are events Minetric already had (a retry, an id sent twice).
	Duplicates int
	// Rejected are events Minetric refused one by one; they are not sent again.
	Rejected []Rejected
	// Failed counts the events of the calls that failed: kept for the next
	// flush (in memory or the Store) when the failure is temporary, else
	// dropped (OnError gets a *DroppedError).
	Failed int
	// Stored counts the events moved to the Store.
	Stored int
}

// Rejected is an event Minetric refused, with why.
type Rejected struct {
	Event Event
	Error EventError
}

// EventError is why one event was refused: CodeInvalidEvent (its id, at or
// player), CodeUnknownType, CodeInvalidData (its data).
type EventError struct {
	Code    string       `json:"code"`
	Message string       `json:"message"`
	Details []FieldError `json:"details,omitempty"`
}

// FieldError is one field of an EventError.
type FieldError struct {
	Path    string `json:"path"`
	Message string `json:"message"`
}

type ingestAnswer struct {
	Accepted   int `json:"accepted"`
	Duplicates int `json:"duplicates"`
	Rejected   []struct {
		Index int        `json:"index"`
		Error EventError `json:"error"`
	} `json:"rejected"`
}

func (r *FlushResult) add(batch Batch, answer *ingestAnswer) {
	r.Accepted += answer.Accepted
	r.Duplicates += answer.Duplicates
	for _, item := range answer.Rejected {
		if item.Index >= 0 && item.Index < len(batch.Events) {
			r.Rejected = append(r.Rejected, Rejected{Event: batch.Events[item.Index], Error: item.Error})
		}
	}
}

// ---- tracking ---------------------------------------------------------------

// Track queues an event and returns its id; it never waits for Minetric. The
// event goes within FlushInterval, or at once when a batch is full. Its ID
// (random) and At (now) are filled in when empty, its Data turned to JSON
// now. Errors: ErrClosed, an event without a type, a player id or data.
func (c *Client) Track(event Event) (string, error) {
	event, err := c.prepare(event)
	if err != nil {
		return "", err
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return "", ErrClosed
	}
	c.queue = append(c.queue, event)
	var dropped []Event
	if over := len(c.queue) - c.maxQueue; over > 0 {
		dropped = slices.Clone(c.queue[:over])
		clear(c.queue[:over])
		c.queue = c.queue[over:]
	}
	full := len(c.queue) >= c.batchSize
	c.mu.Unlock()

	if dropped != nil {
		c.report(&DroppedError{Events: dropped, Err: &Error{
			Code:    CodeQueueFull,
			Message: fmt.Sprintf("queue full: the %d oldest events were dropped", len(dropped)),
		}})
	}
	if full {
		select {
		case c.kick <- struct{}{}:
		default:
		}
	}
	return event.ID, nil
}

// Pending is the number of events waiting in memory (not those in the Store).
func (c *Client) Pending() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.queue)
}

// prepare fills an event in as it is sent: id, time (UTC, milliseconds),
// game, data as JSON.
func (c *Client) prepare(event Event) (Event, error) {
	if event.Type == "" {
		return event, errors.New("minetric: an event needs a type")
	}
	if event.Player.ID == "" {
		return event, errors.New("minetric: an event needs a player id")
	}
	if event.ID == "" {
		event.ID = NewEventID()
	}
	if event.At.IsZero() {
		event.At = c.now()
	}
	event.At = utcMillis(event.At)
	if event.Game == "" {
		event.Game = c.game
	}
	switch data := event.Data.(type) {
	case nil:
		return event, fmt.Errorf("minetric: %s event %s has no data", event.Type, event.ID)
	case json.RawMessage:
		if !json.Valid(data) {
			return event, fmt.Errorf("minetric: %s event %s: data is not JSON", event.Type, event.ID)
		}
	default:
		raw, err := json.Marshal(data)
		if err != nil {
			return event, fmt.Errorf("minetric: %s event %s: %w", event.Type, event.ID, err)
		}
		event.Data = json.RawMessage(raw)
	}
	return event, nil
}

// ---- flushing ---------------------------------------------------------------

type flushCall struct {
	ctx   context.Context
	final bool
	out   chan flushOutcome
}

type flushOutcome struct {
	result FlushResult
	err    error
}

// Flush sends what is queued (and stored) now, and waits for it. The error
// is the first failure met (the events stay queued when it is temporary);
// the result says what went.
func (c *Client) Flush(ctx context.Context) (FlushResult, error) {
	c.mu.Lock()
	closed := c.closed
	c.mu.Unlock()
	if closed {
		return FlushResult{}, ErrClosed
	}
	return c.call(ctx, false)
}

// Close stops taking events, sends what is queued, and stops the flusher.
// What ctx doesn't leave time to deliver goes to the Store (given up to 5 s
// more), else is dropped (OnError). Call it before the process exits.
func (c *Client) Close(ctx context.Context) (FlushResult, error) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return FlushResult{}, ErrClosed
	}
	c.closed = true
	c.mu.Unlock()
	// A background flush still running stops waiting when ctx ends
	stop := context.AfterFunc(ctx, c.cancelBg)
	defer stop()
	return c.call(ctx, true)
}

func (c *Client) call(ctx context.Context, final bool) (FlushResult, error) {
	call := &flushCall{ctx: ctx, final: final, out: make(chan flushOutcome, 1)}
	if final {
		// Close waits for the loop whatever happens: ctx ending cancels its work
		c.calls <- call
	} else {
		select {
		case c.calls <- call:
		case <-ctx.Done():
			return FlushResult{}, ctx.Err()
		case <-c.done:
			return FlushResult{}, ErrClosed
		}
	}
	out := <-call.out
	return out.result, out.err
}

// run is the flusher: every FlushInterval, when a batch fills up, and on Flush
// and Close. One goroutine sends everything, one batch at a time.
func (c *Client) run() {
	defer close(c.done)
	defer c.cancelBg()
	ticker := time.NewTicker(c.flushInterval)
	defer ticker.Stop()
	for {
		select {
		case call := <-c.calls:
			result, err := c.drain(call.ctx, call.final)
			call.out <- flushOutcome{result, err}
			if call.final {
				return
			}
		case <-c.kick:
			_, _ = c.drain(c.bgCtx, false)
		case <-ticker.C:
			if c.store != nil && !c.storeMayHold {
				if c.storeIdle++; c.storeIdle >= c.storeRecheck {
					c.storeMayHold, c.storeIdle = true, 0
				}
			}
			if c.storeMayHold || c.Pending() > 0 {
				_, _ = c.drain(c.bgCtx, false)
			}
		}
	}
}

// drain sends the Store's batches, then the queue's. When Minetric can't take
// one, what is queued goes to the Store (if any) or waits for the next flush;
// a final drain drops what is left.
func (c *Client) drain(ctx context.Context, final bool) (FlushResult, error) {
	var result FlushResult
	var failure *Error
	down := false
	if c.store != nil && c.storeMayHold {
		down, failure = c.drainStore(ctx, &result)
	}
	for !down {
		batch, ok := c.take()
		if !ok {
			break
		}
		answer, err := c.sendBatch(ctx, "/v1/events", batch)
		if err == nil {
			result.add(batch, answer)
			continue
		}
		result.Failed += len(batch.Events)
		if failure == nil {
			failure = err
		}
		if err.Retryable() {
			// Back at the front, same ids: sent again by the next flush, or stored below
			c.putBack(batch)
			c.report(err)
			down = true
			break
		}
		c.report(&DroppedError{Events: batch.Events, Err: err})
	}
	if down && c.store != nil {
		result.Stored += c.spill(ctx, final)
	}
	var lost *DroppedError
	if final {
		if events := c.takeAll(); len(events) > 0 {
			reason := failure
			if reason == nil {
				reason = &Error{Code: CodeNetwork, Message: "the client closed before they were sent"}
			}
			lost = &DroppedError{Events: events, Err: reason}
			c.report(lost)
		}
	}
	c.reportRejected(result.Rejected)
	if lost != nil {
		return result, lost
	}
	if failure != nil {
		return result, failure
	}
	return result, nil
}

// drainStore sends stored batches, oldest first. down: Minetric could not take
// one (it stays stored).
func (c *Client) drainStore(ctx context.Context, result *FlushResult) (down bool, failure *Error) {
	for {
		key, batch, err := c.store.Peek(ctx)
		if err != nil {
			c.report(fmt.Errorf("minetric: reading the store: %w", err))
			return false, failure
		}
		if batch == nil {
			c.storeMayHold = false
			return false, failure
		}
		for i := range batch.Events {
			batch.Events[i].Game = batch.Game
		}
		if len(batch.Events) > 0 {
			answer, sendErr := c.sendBatch(ctx, "/v1/events", *batch)
			switch {
			case sendErr == nil:
				result.add(*batch, answer)
			case sendErr.Retryable():
				result.Failed += len(batch.Events)
				c.report(sendErr)
				return true, sendErr
			default:
				result.Failed += len(batch.Events)
				if failure == nil {
					failure = sendErr
				}
				c.report(&DroppedError{Events: batch.Events, Err: sendErr})
			}
		}
		if err := c.store.Remove(ctx, key); err != nil {
			// Peek would give it again: the next flush sends it again (a no-op for Minetric)
			c.report(fmt.Errorf("minetric: removing a sent batch from the store: %w", err))
			return false, failure
		}
	}
}

// spill moves what is queued to the Store; what it refuses stays queued.
func (c *Client) spill(ctx context.Context, final bool) int {
	if final || ctx.Err() != nil {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(context.WithoutCancel(ctx), storeGrace)
		defer cancel()
	}
	stored := 0
	for {
		batch, ok := c.take()
		if !ok {
			return stored
		}
		if err := c.store.Save(ctx, batch); err != nil {
			c.putBack(batch)
			c.report(fmt.Errorf("minetric: saving %d events in the store: %w", len(batch.Events), err))
			return stored
		}
		c.storeMayHold = true
		stored += len(batch.Events)
	}
}

// take removes the next batch from the queue: up to batchSize events of the
// oldest event's game, in order.
func (c *Client) take() (Batch, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.queue) == 0 {
		return Batch{}, false
	}
	game := c.queue[0].Game
	events := make([]Event, 0, min(c.batchSize, len(c.queue)))
	rest := c.queue[:0]
	for _, event := range c.queue {
		if event.Game == game && len(events) < c.batchSize {
			events = append(events, event)
		} else {
			rest = append(rest, event)
		}
	}
	clear(c.queue[len(rest):])
	c.queue = rest
	return Batch{Game: game, Events: events}, true
}

func (c *Client) putBack(batch Batch) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.queue = append(slices.Clone(batch.Events), c.queue...)
}

func (c *Client) takeAll() []Event {
	c.mu.Lock()
	defer c.mu.Unlock()
	events := c.queue
	c.queue = nil
	return events
}

func (c *Client) sendBatch(ctx context.Context, path string, batch Batch) (*ingestAnswer, *Error) {
	payload, err := json.Marshal(batch)
	if err != nil {
		// prepare made every event's data JSON: not reached
		return nil, &Error{Status: http.StatusBadRequest, Code: CodeInvalidRequest, Message: "the batch is not JSON: " + err.Error(), Err: err}
	}
	resp, apiErr := c.do(ctx, http.MethodPost, path, payload, nil, retryAll)
	if apiErr != nil {
		return nil, apiErr
	}
	if resp.status != http.StatusAccepted && resp.status != http.StatusOK {
		return nil, errorOf(resp)
	}
	var answer ingestAnswer
	if err := json.Unmarshal(resp.body, &answer); err != nil {
		// Minetric took the batch (202): counted as accepted rather than sent again
		answer = ingestAnswer{Accepted: len(batch.Events)}
	}
	return &answer, nil
}

// ---- import -----------------------------------------------------------------

// Import sends history through POST /v1/import, at once (not queued): batches
// per game, in order, each retried like the queue's. Build its events with
// ImportedJoin, ImportedPlaytime, Purchase… and give them stable ids (WithID),
// so an import run again counts nothing twice. On a failure retries could not
// get through it returns what was sent so far (Failed: the events not sent)
// and the error.
func (c *Client) Import(ctx context.Context, events []Event) (FlushResult, error) {
	var result FlushResult
	byGame := map[string][]Event{}
	var games []string
	for i, event := range events {
		event, err := c.prepare(event)
		if err != nil {
			return result, fmt.Errorf("minetric: import event %d: %w", i, err)
		}
		if _, seen := byGame[event.Game]; !seen {
			games = append(games, event.Game)
		}
		byGame[event.Game] = append(byGame[event.Game], event)
	}
	var batches []Batch
	for _, game := range games {
		for chunk := range slices.Chunk(byGame[game], c.batchSize) {
			batches = append(batches, Batch{Game: game, Events: chunk})
		}
	}
	for i, batch := range batches {
		answer, err := c.sendBatch(ctx, "/v1/import", batch)
		if err != nil {
			for _, rest := range batches[i:] {
				result.Failed += len(rest.Events)
			}
			return result, err
		}
		result.add(batch, answer)
	}
	return result, nil
}
