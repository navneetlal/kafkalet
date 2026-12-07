package stream

import (
	"context"
	"fmt"
	"sync"

	"github.com/twmb/franz-go/pkg/kgo"
	"kafkalet/internal/broker"
	"kafkalet/internal/profile"
)

// ConsumerSession joins a named consumer group and tracks offset commits.
// Auto-commit is disabled — the user must call Commit explicitly to persist progress.
type ConsumerSession struct {
	id         string
	groupID    string
	client     *kgo.Client
	cancel     context.CancelFunc
	paused     bool
	pauseCh    chan struct{}
	resumeCh   chan struct{}
	pauseMu    sync.Mutex
}

func (s *ConsumerSession) ID() string { return s.id }

func (s *ConsumerSession) Stop() { s.cancel() }

func (s *ConsumerSession) Pause() {
	s.pauseMu.Lock()
	defer s.pauseMu.Unlock()
	if !s.paused {
		s.paused = true
		s.pauseCh = make(chan struct{})
	}
}

func (s *ConsumerSession) Resume() {
	s.pauseMu.Lock()
	defer s.pauseMu.Unlock()
	if s.paused {
		s.paused = false
		close(s.pauseCh)
		s.pauseCh = nil
	}
}

func (s *ConsumerSession) IsPaused() bool {
	s.pauseMu.Lock()
	defer s.pauseMu.Unlock()
	return s.paused
}

// Commit persists all marked-but-not-yet-committed offsets to Kafka.
// Called on explicit user action ("Commit" button in the UI).
func (s *ConsumerSession) Commit(ctx context.Context) error {
	return s.client.CommitUncommittedOffsets(ctx)
}

// newConsumer creates a ConsumerSession and starts the poll goroutine.
// decode converts raw record value bytes to a display string (e.g. Avro → JSON).
// decodeKey converts raw key bytes (display, decoded) strings.
func newConsumer(
	appCtx context.Context,
	sessionID string,
	b profile.Broker,
	password string,
	topic string,
	groupID string,
	resetOffset kgo.Offset,
	decode func([]byte) decodedValue,
	decodeKey func([]byte) decodedKey,
	emit func(KafkaMessage),
	status func(StreamStatus),
) (*ConsumerSession, error) {
	sessCtx, cancel := context.WithCancel(appCtx)
	h := newHealth(sessCtx, status)
	client, err := broker.NewClient(b, password,
		kgo.ConsumerGroup(groupID),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(resetOffset),
		kgo.DisableAutoCommit(),
		h.hooks(),
	)
	if err != nil {
		cancel()
		return nil, fmt.Errorf("consumer %s: %w", sessionID, err)
	}

	s := &ConsumerSession{
		id:      sessionID,
		groupID: groupID,
		client:  client,
		cancel:  cancel,
		pauseCh: make(chan struct{}),
	}

	go s.pollLoop(sessCtx, h, decode, decodeKey, emit)
	return s, nil
}

func (s *ConsumerSession) pollLoop(ctx context.Context, h *health, decode func([]byte) decodedValue, decodeKey func([]byte) decodedKey, emit func(KafkaMessage)) {
	defer s.client.Close()

	for {
		s.pauseMu.Lock()
		paused := s.paused
		pauseCh := s.pauseCh
		s.pauseMu.Unlock()

		if paused {
			select {
			case <-ctx.Done():
				return
			case <-pauseCh:
				continue
			}
		}

		fetches := s.client.PollFetches(ctx)

		if ctx.Err() != nil {
			return
		}

		h.fetchErrors(fetches)

		fetches.EachRecord(func(r *kgo.Record) {
			// Mark the record so it can be committed via CommitUncommittedOffsets.
			s.client.MarkCommitRecords(r)
			emit(toMessage(r, decode, decodeKey))
		})
	}
}
