package stream

import (
	"context"
	"fmt"
	"sync"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"kafkalet/internal/apperr"
	"kafkalet/internal/profile"
	"kafkalet/internal/schema"
)

// EmitFunc is a goroutine-safe function that sends an event to the frontend.
type EmitFunc func(eventName string, data any)

// ObserverOpts configures a new observer session.
type ObserverOpts struct {
	// StartOffset: "latest" (default) | "earliest"
	// Ignored when PartitionOffsets is non-nil.
	StartOffset string
	// PartitionOffsets, when non-nil, seeks each partition to an exact offset.
	// Supersedes StartOffset.
	PartitionOffsets map[int32]int64
	// Registry, when non-nil, decodes Avro messages using the Confluent wire format.
	Registry *schema.Registry
}

// ConsumerOpts configures a new consumer group session.
type ConsumerOpts struct {
	GroupID string
	// StartOffset: "latest" (default) | "earliest"
	// Applied only when the group has no committed offsets yet.
	StartOffset string
	// Registry, when non-nil, decodes Avro messages using the Confluent wire format.
	Registry *schema.Registry
}

// Manager owns all active sessions and handles their lifecycle.
type Manager struct {
	mu             sync.RWMutex
	sessions       map[string]Session
	brokerSessions map[string][]string // brokerID -> []sessionID
	ctx            context.Context
	emit           EmitFunc
}

// NewManager creates a Manager. ctx is the application-level context.
// emit wraps runtime.EventsEmit — must be goroutine-safe.
func NewManager(ctx context.Context, emit EmitFunc) *Manager {
	return &Manager{
		sessions:       make(map[string]Session),
		brokerSessions: make(map[string][]string),
		ctx:            ctx,
		emit:           emit,
	}
}

// StartObserver starts a new observer session and returns the session ID.
func (m *Manager) StartObserver(b profile.Broker, password, topic string, opts ObserverOpts) (string, error) {
	var consumeOpts []kgo.Opt
	if len(opts.PartitionOffsets) > 0 {
		partitions := map[string]map[int32]kgo.Offset{topic: {}}
		for p, off := range opts.PartitionOffsets {
			partitions[topic][p] = kgo.NewOffset().At(off)
		}
		consumeOpts = []kgo.Opt{kgo.ConsumePartitions(partitions)}
	} else {
		startOffset := kgo.NewOffset().AtEnd()
		if opts.StartOffset == "earliest" {
			startOffset = kgo.NewOffset().AtStart()
		}
		consumeOpts = []kgo.Opt{
			kgo.ConsumeTopics(topic),
			kgo.ConsumeResetOffset(startOffset),
		}
	}

	sessionID := uuid.NewString()
	decodeKey := buildKeyDecode(opts.Registry, topic)
	obs, err := newObserver(m.ctx, sessionID, b, password, consumeOpts,
		buildDecode(opts.Registry),
		decodeKey,
		func(msg KafkaMessage) { m.emit("stream:"+sessionID, msg) },
		func(st StreamStatus) { m.emit(StatusEventPrefix+sessionID, st) },
	)
	if err != nil {
		return "", fmt.Errorf("start observer: %w", err)
	}

	m.mu.Lock()
	m.sessions[sessionID] = obs
	m.brokerSessions[b.ID] = append(m.brokerSessions[b.ID], sessionID)
	m.mu.Unlock()

	return sessionID, nil
}

// StartConsumer starts a new consumer group session and returns the session ID.
func (m *Manager) StartConsumer(b profile.Broker, password, topic string, opts ConsumerOpts) (string, error) {
	resetOffset := kgo.NewOffset().AtEnd()
	if opts.StartOffset == "earliest" {
		resetOffset = kgo.NewOffset().AtStart()
	}

	sessionID := uuid.NewString()
	decodeKey := buildKeyDecode(opts.Registry, topic)
	cons, err := newConsumer(m.ctx, sessionID, b, password, topic, opts.GroupID, resetOffset,
		buildDecode(opts.Registry),
		decodeKey,
		func(msg KafkaMessage) { m.emit("stream:"+sessionID, msg) },
		func(st StreamStatus) { m.emit(StatusEventPrefix+sessionID, st) },
	)
	if err != nil {
		return "", fmt.Errorf("start consumer: %w", err)
	}

	m.mu.Lock()
	m.sessions[sessionID] = cons
	m.brokerSessions[b.ID] = append(m.brokerSessions[b.ID], sessionID)
	m.mu.Unlock()

	return sessionID, nil
}

// decodedValue is what a value decoder produces for one record.
type decodedValue struct {
	text     string // what goes into KafkaMessage.Value
	encoding string // KafkaMessage.ValueEncoding
	err      string // KafkaMessage.DecodeError
}

// buildDecode returns a value-decode function backed by Schema Registry (if reg != nil).
// The original bytes are never lost: when a value only looks like Schema Registry
// wire format (leading 0x00) but can't be decoded — unknown schema id, not Avro at
// all — it is returned raw (UTF-8 or base64) with DecodeError set.
func buildDecode(reg *schema.Registry) func([]byte) decodedValue {
	raw := func(b []byte) decodedValue {
		return decodedValue{text: safeString(b), encoding: rawEncoding(b)}
	}
	if reg == nil {
		return raw
	}
	return func(b []byte) decodedValue {
		if b == nil {
			return raw(b)
		}
		decoded, ok, err := schema.TryDecodeAvro(reg, b)
		switch {
		case !ok:
			return raw(b)
		case err != nil:
			d := raw(b)
			d.err = fmt.Sprintf("avro: %v", err)
			return d
		default:
			return decodedValue{text: decoded, encoding: "avro"}
		}
	}
}

// decodedKey is what a key decoder produces for one record.
type decodedKey struct {
	raw      string // KafkaMessage.Key: lossless UTF-8 or base64
	decoded  string // KafkaMessage.DecodedKey: Avro JSON, hex for binary, or ""
	encoding string // KafkaMessage.KeyEncoding
}

// buildKeyDecode returns a key-decode function, backed by Schema Registry when
// reg != nil. Key is always the lossless raw form (same with or without a
// registry); DecodedKey is the display form: Avro JSON, else hex for binary.
func buildKeyDecode(reg *schema.Registry, topic string) func([]byte) decodedKey {
	return func(b []byte) decodedKey {
		k := decodedKey{raw: safeString(b), encoding: rawEncoding(b)}
		if len(b) == 0 {
			return k
		}
		if reg != nil {
			if decoded, ok, err := schema.TryDecodeAvroKey(reg, topic, b); ok && err == nil {
				k.decoded = decoded
				return k
			}
		}
		if !utf8.Valid(b) {
			k.decoded = toHex(b)
		}
		return k
	}
}

// NewRecordDecoder returns a function that turns a record into the frontend
// payload, decoding via Schema Registry when reg != nil. Shared with search so
// both report keys/values, encodings and decode errors the same way.
func NewRecordDecoder(reg *schema.Registry, topic string) func(*kgo.Record) KafkaMessage {
	decode, decodeKey := buildDecode(reg), buildKeyDecode(reg, topic)
	return func(r *kgo.Record) KafkaMessage { return toMessage(r, decode, decodeKey) }
}

// toMessage builds the frontend payload for a record.
func toMessage(r *kgo.Record, decode func([]byte) decodedValue, decodeKey func([]byte) decodedKey) KafkaMessage {
	k := decodeKey(r.Key)
	v := decode(r.Value)
	return KafkaMessage{
		Topic:         r.Topic,
		Partition:     r.Partition,
		Offset:        r.Offset,
		Key:           k.raw,
		DecodedKey:    k.decoded,
		KeyEncoding:   k.encoding,
		Value:         v.text,
		ValueEncoding: v.encoding,
		DecodeError:   v.err,
		Timestamp:     r.Timestamp,
		Headers:       convertHeaders(r.Headers),
	}
}

// CommitSession commits all marked-but-not-yet-committed offsets for a consumer session.
// Returns an error if the session is not found or is not a consumer session.
func (m *Manager) CommitSession(ctx context.Context, sessionID string) error {
	m.mu.RLock()
	s, ok := m.sessions[sessionID]
	m.mu.RUnlock()
	if !ok {
		return apperr.NotFound("session", sessionID)
	}
	cs, ok := s.(*ConsumerSession)
	if !ok {
		return apperr.Validation("session", "not a consumer session")
	}
	return cs.Commit(ctx)
}

// Stop cancels a session and removes it from the registry.
func (m *Manager) Stop(sessionID string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if s, ok := m.sessions[sessionID]; ok {
		s.Stop()
		delete(m.sessions, sessionID)
	}
}

// Pause pauses a session without removing it.
func (m *Manager) Pause(sessionID string) {
	m.mu.RLock()
	s, ok := m.sessions[sessionID]
	m.mu.RUnlock()
	
	if !ok {
		return
	}
	
	// Type assert to concrete types that have Pause method
	switch sess := s.(type) {
	case *ObserverSession:
		sess.Pause()
	case *ConsumerSession:
		sess.Pause()
	}
}

// Resume resumes a paused session.
func (m *Manager) Resume(sessionID string) {
	m.mu.RLock()
	s, ok := m.sessions[sessionID]
	m.mu.RUnlock()
	
	if !ok {
		return
	}
	
	// Type assert to concrete types that have Resume method
	switch sess := s.(type) {
	case *ObserverSession:
		sess.Resume()
	case *ConsumerSession:
		sess.Resume()
	}
}

// IsPaused returns true if the session is paused.
func (m *Manager) IsPaused(sessionID string) bool {
	m.mu.RLock()
	s, ok := m.sessions[sessionID]
	m.mu.RUnlock()
	
	if !ok {
		return false
	}
	
	// Type assert to concrete types that have IsPaused method
	switch sess := s.(type) {
	case *ObserverSession:
		return sess.IsPaused()
	case *ConsumerSession:
		return sess.IsPaused()
	default:
		return false
	}
}

// StopBroker stops all sessions for the given broker ID.
func (m *Manager) StopBroker(brokerID string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, sid := range m.brokerSessions[brokerID] {
		if s, ok := m.sessions[sid]; ok {
			s.Stop()
			delete(m.sessions, sid)
		}
	}
	delete(m.brokerSessions, brokerID)
}

// StopAll cancels all active sessions (called on profile switch).
func (m *Manager) StopAll() {
	m.mu.Lock()
	defer m.mu.Unlock()
	for id, s := range m.sessions {
		s.Stop()
		delete(m.sessions, id)
	}
	m.brokerSessions = make(map[string][]string)
}
