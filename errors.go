package minetric

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// The API's error codes (Error.Code), and the client's own.
const (
	// Any operation
	CodeMissingAPIKey  = "missing_api_key"
	CodeInvalidAPIKey  = "invalid_api_key"
	CodeGameRequired   = "game_required"
	CodeInvalidRequest = "invalid_request"
	CodeGameNotAllowed = "game_not_allowed"
	CodeUnknownGame    = "unknown_game"
	CodeRateLimited    = "rate_limited"
	CodeUnavailable    = "unavailable"

	// /v1/events and /v1/import, the whole call
	CodeInvalidJSON     = "invalid_json"
	CodePayloadTooLarge = "payload_too_large"

	// /v1/players/{id} and /v1/claims
	CodeUnknownPlayer  = "unknown_player"
	CodeAlreadyClaimed = "already_claimed"
	CodeNoWelcome      = "no_welcome"

	// One event refused in a batch (Rejected.Error.Code)
	CodeInvalidEvent = "invalid_event"
	CodeUnknownType  = "unknown_type"
	CodeInvalidData  = "invalid_data"

	// The client's own: Minetric not reached (or the context ended), an answer
	// without the API's error body, events pushed out of a full queue
	CodeNetwork   = "network"
	CodeHTTPError = "http_error"
	CodeQueueFull = "queue_full"
)

// ErrClosed is returned by calls made after Close.
var ErrClosed = errors.New("minetric: client closed")

// Error is a call that failed: the API's `{"error": {"code", "message",
// "details"}}`, or the network. Match it with errors.As.
type Error struct {
	// Status is the HTTP status; 0 when Minetric was not reached.
	Status int
	// Code is the API's error code (CodeInvalidAPIKey…), or CodeNetwork,
	// CodeHTTPError, CodeQueueFull.
	Code    string
	Message string
	// Details as the API sent them: the fields of an invalid_request, the
	// partner of an already_claimed.
	Details json.RawMessage
	// RetryAfter is the answer's Retry-After (429, 503), else 0.
	RetryAfter time.Duration
	// Err is the network or context error behind a CodeNetwork.
	Err error
}

func (e *Error) Error() string {
	if e.Status == 0 {
		return "minetric: " + e.Message
	}
	return fmt.Sprintf("minetric: %s (%d %s)", e.Message, e.Status, e.Code)
}

func (e *Error) Unwrap() error { return e.Err }

// Retryable says whether trying again later may work: the network, 429, 5xx.
func (e *Error) Retryable() bool {
	return e.Status == 0 || e.Status == http.StatusTooManyRequests || e.Status >= 500
}

// ErrorCode is the Code of the *Error in err's chain, "" when there is none.
func ErrorCode(err error) string {
	var apiErr *Error
	if errors.As(err, &apiErr) {
		return apiErr.Code
	}
	return ""
}

// DroppedError is what OnError gets when events are given up: a batch Minetric
// refused as a whole (400, 401, 403, 404, 413: Err is the API's), the oldest
// events of a full queue (CodeQueueFull), or what Close could neither send nor
// store. Events carry their Game, so a service can log or keep them.
type DroppedError struct {
	Events []Event
	Err    *Error
}

func (e *DroppedError) Error() string {
	return fmt.Sprintf("minetric: %d events dropped: %v", len(e.Events), e.Err)
}

func (e *DroppedError) Unwrap() error { return e.Err }

func networkError(err error) *Error {
	return &Error{Code: CodeNetwork, Message: "Minetric could not be reached: " + err.Error(), Err: err}
}

// errorOf reads an answer's error body.
func errorOf(r *response) *Error {
	e := &Error{
		Status:     r.status,
		Code:       CodeHTTPError,
		Message:    fmt.Sprintf("Minetric answered %d", r.status),
		RetryAfter: retryAfter(r.header),
	}
	var body struct {
		Error *struct {
			Code    string          `json:"code"`
			Message string          `json:"message"`
			Details json.RawMessage `json:"details"`
		} `json:"error"`
	}
	if json.Unmarshal(r.body, &body) == nil && body.Error != nil {
		if body.Error.Code != "" {
			e.Code = body.Error.Code
		}
		if body.Error.Message != "" {
			e.Message = body.Error.Message
		}
		e.Details = body.Error.Details
	}
	return e
}

// retryAfter reads Retry-After in seconds (what Minetric sends), 0 without one.
func retryAfter(header http.Header) time.Duration {
	seconds, err := strconv.ParseFloat(strings.TrimSpace(header.Get("Retry-After")), 64)
	if err != nil || seconds <= 0 {
		return 0
	}
	return time.Duration(seconds * float64(time.Second))
}
