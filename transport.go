package minetric

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"time"
)

// Answers above this are cut (the partners feed is the largest, far below).
const maxAnswerBytes = 32 << 20

type response struct {
	status int
	header http.Header
	body   []byte
}

type retryPolicy int

const (
	// Network errors, 429 and 5xx: reads and events, whose retries are safe
	retryAll retryPolicy = iota
	// 429 only: claims, which a lost answer must not send twice
	retryRateLimit
)

// do makes a call with its retries. It answers whatever status Minetric gave
// last; the error is only for a call that never got an answer.
func (c *Client) do(ctx context.Context, method, path string, payload []byte, header map[string]string, policy retryPolicy) (*response, *Error) {
	for attempt := 0; ; attempt++ {
		canRetry := attempt < c.maxRetries
		resp, err := c.once(ctx, method, path, payload, header)
		if err != nil {
			if ctx.Err() != nil {
				return nil, networkError(ctx.Err())
			}
			if canRetry && policy == retryAll {
				if err := c.sleep(ctx, c.backoff(attempt)); err != nil {
					return nil, networkError(err)
				}
				continue
			}
			return nil, networkError(err)
		}
		retryable := resp.status == http.StatusTooManyRequests || (policy == retryAll && resp.status >= 500)
		if retryable && canRetry {
			if err := c.sleep(ctx, c.retryDelay(resp.header, attempt)); err != nil {
				return nil, networkError(err)
			}
			continue
		}
		return resp, nil
	}
}

func (c *Client) once(ctx context.Context, method, path string, payload []byte, header map[string]string) (*response, error) {
	if c.requestTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, c.requestTimeout)
		defer cancel()
	}
	var body io.Reader
	if payload != nil {
		body = bytes.NewReader(payload)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+c.apiKey)
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", c.userAgent)
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for name, value := range header {
		req.Header.Set(name, value)
	}
	res, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	data, err := io.ReadAll(io.LimitReader(res.Body, maxAnswerBytes))
	if err != nil {
		return nil, err
	}
	return &response{status: res.StatusCode, header: res.Header, body: data}, nil
}

// backoff is RetryBase doubled per attempt, capped, the upper half jittered.
func (c *Client) backoff(attempt int) time.Duration {
	delay := c.retryBase
	for range attempt {
		if delay >= c.maxRetryDelay {
			break
		}
		delay *= 2
	}
	delay = min(delay, c.maxRetryDelay)
	return delay/2 + time.Duration(c.random()*float64(delay/2))
}

// retryDelay is the answer's Retry-After (capped), else the backoff.
func (c *Client) retryDelay(header http.Header, attempt int) time.Duration {
	if wait := retryAfter(header); wait > 0 {
		return min(wait, c.maxRetryDelay)
	}
	return c.backoff(attempt)
}
