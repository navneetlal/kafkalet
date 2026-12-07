package broker

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"kafkalet/internal/profile"
)

// ProduceHeader is a single Kafka record header.
type ProduceHeader struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

// ProduceRequest carries the fields needed to produce a single message.
type ProduceRequest struct {
	Topic     string          `json:"topic"`
	Partition int32           `json:"partition"` // -1 = let Kafka choose
	Key       string          `json:"key"`       // "" = null key (Kafka's partitioner spreads keyless records)
	Value     string          `json:"value"`     // "" = zero-length value
	NullValue bool            `json:"nullValue"` // true = null value (tombstone); Value is ignored
	Headers   []ProduceHeader `json:"headers"`
}

// ProduceMessage produces a single message synchronously and waits for acks.
func ProduceMessage(ctx context.Context, b profile.Broker, password string, req ProduceRequest) error {
	ctx, cancel := context.WithTimeout(ctx, TimeoutProduce)
	defer cancel()

	conn := &lastConnectError{}
	extra := []kgo.Opt{kgo.WithHooks(conn)}
	if req.Partition >= 0 {
		extra = append(extra, kgo.RecordPartitioner(kgo.ManualPartitioner()))
	}

	client, err := NewClient(b, password, extra...)
	if err != nil {
		return fmt.Errorf("create client: %w", err)
	}
	defer client.Close()

	// nil and zero-length are different on the wire: a nil key is "no key" (the
	// default partitioner spreads such records), a nil value is a tombstone.
	record := &kgo.Record{Topic: req.Topic}
	if req.Key != "" {
		record.Key = []byte(req.Key)
	}
	if !req.NullValue {
		record.Value = []byte(req.Value)
		if record.Value == nil {
			record.Value = []byte{}
		}
	}
	if req.Partition >= 0 {
		record.Partition = req.Partition
	}
	for _, h := range req.Headers {
		record.Headers = append(record.Headers, kgo.RecordHeader{Key: h.Key, Value: []byte(h.Value)})
	}

	results := client.ProduceSync(ctx, record)
	if err := results.FirstErr(); err != nil {
		// On timeout franz-go only reports "context deadline exceeded";
		// name the connection failure behind it when there was one.
		// The dial timeout equals the produce timeout, so a dial still in
		// flight at the deadline has not reported its error yet: "never
		// connected" is what marks the broker unreachable.
		if errors.Is(err, context.DeadlineExceeded) {
			if connected, cerr := conn.get(); !connected {
				if cerr == nil {
					cerr = fmt.Errorf("still connecting to %s: %w", strings.Join(b.Addresses, ", "), err)
				}
				return fmt.Errorf("produce: no broker reachable within %s: %w", TimeoutProduce, classifyConnectError(cerr))
			}
			return fmt.Errorf("produce: no acknowledgement within %s: %w", TimeoutProduce, err)
		}
		return fmt.Errorf("produce: %w", err)
	}
	return nil
}

// lastConnectError is a client hook recording whether any broker connection
// succeeded and the last one that failed.
type lastConnectError struct {
	mu        sync.Mutex
	connected bool
	err       error
}

func (l *lastConnectError) OnBrokerConnect(_ kgo.BrokerMetadata, _ time.Duration, _ net.Conn, err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if err != nil {
		l.err = err
	} else {
		l.connected = true
	}
}

func (l *lastConnectError) get() (connected bool, err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.connected, l.err
}
