package stream

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// StatusEventPrefix + sessionID is the event that carries StreamStatus updates.
// (Kept distinct from "stream:<id>", which carries messages.)
const StatusEventPrefix = "stream-status:"

// StreamStatus reports a session's connection health to the frontend. It is
// emitted only on changes: when a problem starts (and again if the error text
// changes, at most every errorRepeat), and once when it clears.
type StreamStatus struct {
	State string    `json:"state"` // "error" | "ok"
	Error string    `json:"error,omitempty"`
	Since time.Time `json:"since"`
}

const (
	// errorRepeat limits how often the same error is re-sent while it persists.
	errorRepeat = 10 * time.Second
	// quietPeriod: a problem is considered over when no new failure has been
	// seen for this long. franz-go retries a failing broker at least every
	// dial timeout (10s), so a persisting problem keeps refreshing lastFailure;
	// a broker that left the cluster stops being dialled and the state clears.
	quietPeriod = 30 * time.Second
)

// health tracks one session's connection state. Sources of failure:
//   - the client's OnBrokerConnect hook (dial, TLS and SASL failures: these
//     never surface through PollFetches, the client just keeps retrying);
//   - fetch errors from PollFetches (e.g. GROUP_AUTHORIZATION_FAILED).
//
// A problem clears only after quietPeriod without failures. Records arriving do
// not clear it: with one broker down the others keep delivering, and clearing
// on every batch would flap error/ok (and toast) on each retry.
type health struct {
	ctx  context.Context
	emit func(StreamStatus)

	mu          sync.Mutex
	failing     bool
	lastErr     string
	lastSent    time.Time
	lastFailure time.Time
	since       time.Time
}

func newHealth(ctx context.Context, emit func(StreamStatus)) *health {
	h := &health{ctx: ctx, emit: emit}
	go h.watchQuiet()
	return h
}

// fail records a failure; errors caused by the session itself stopping are ignored.
func (h *health) fail(err error, format string, args ...any) {
	if h.ctx.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, kgo.ErrClientClosed) {
		return
	}
	msg := fmt.Sprintf(format, args...)
	now := time.Now()

	h.mu.Lock()
	h.lastFailure = now
	if h.failing && msg == h.lastErr && now.Sub(h.lastSent) < errorRepeat {
		h.mu.Unlock()
		return
	}
	if !h.failing {
		h.since = now
	}
	h.failing, h.lastErr, h.lastSent = true, msg, now
	st := StreamStatus{State: "error", Error: msg, Since: h.since}
	h.mu.Unlock()

	slog.Warn("stream problem", "err", msg)
	h.emit(st)
}

// ok clears a failing state.
func (h *health) ok() {
	h.mu.Lock()
	if !h.failing {
		h.mu.Unlock()
		return
	}
	h.failing, h.lastErr = false, ""
	h.mu.Unlock()
	h.emit(StreamStatus{State: "ok", Since: time.Now()})
}

func (h *health) watchQuiet() {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-h.ctx.Done():
			return
		case <-t.C:
			h.mu.Lock()
			quiet := h.failing && time.Since(h.lastFailure) >= quietPeriod
			h.mu.Unlock()
			if quiet {
				h.ok()
			}
		}
	}
}

// hooks returns the client option that feeds connection failures into h.
func (h *health) hooks() kgo.Opt { return kgo.WithHooks(connectHook{h}) }

type connectHook struct{ h *health }

func (c connectHook) OnBrokerConnect(meta kgo.BrokerMetadata, _ time.Duration, _ net.Conn, err error) {
	if err != nil {
		c.h.fail(err, "cannot connect to %s: %v", net.JoinHostPort(meta.Host, fmt.Sprint(meta.Port)), err)
	}
}

// fetchErrors reports the errors of one poll; returns true if there were any.
func (h *health) fetchErrors(fetches kgo.Fetches) bool {
	had := false
	fetches.EachError(func(t string, p int32, err error) {
		had = true
		if t == "" {
			h.fail(err, "%v", err)
		} else {
			h.fail(err, "%s/%d: %v", t, p, err)
		}
	})
	return had
}
