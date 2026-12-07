package search

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"kafkalet/internal/broker"
	"kafkalet/internal/profile"
	"kafkalet/internal/schema"
	"kafkalet/internal/stream"
)

const progressInterval = 1000

// EmitFunc sends an event to the frontend (goroutine-safe).
type EmitFunc func(eventName string, data any)

// SearchSession scans a topic for messages matching a pattern.
type SearchSession struct {
	id     string
	client *kgo.Client
	cancel context.CancelFunc
}

func (s *SearchSession) ID() string { return s.id }
func (s *SearchSession) Stop()      { s.cancel() }

// matcher checks whether a string matches the search pattern.
type matcher func(s string) bool

func buildMatcher(pattern string, useRegex bool) (matcher, error) {
	if pattern == "" {
		return nil, nil
	}
	if useRegex {
		re, err := regexp.Compile(pattern)
		if err != nil {
			return nil, fmt.Errorf("invalid regex %q: %w", pattern, err)
		}
		return re.MatchString, nil
	}
	lower := strings.ToLower(pattern)
	return func(s string) bool {
		return strings.Contains(strings.ToLower(s), lower)
	}, nil
}

// newSearchSession creates and starts a search session.
func newSearchSession(
	appCtx context.Context,
	sessionID string,
	b profile.Broker,
	password string,
	req SearchRequest,
	reg *schema.Registry,
	emit EmitFunc,
) (*SearchSession, error) {
	// Build matchers
	keyMatcher, err := buildMatcher(req.KeyPattern, req.UseRegex)
	if err != nil {
		return nil, err
	}
	valueMatcher, err := buildMatcher(req.ValuePattern, req.UseRegex)
	if err != nil {
		return nil, err
	}

	// Resolve start/end offsets via kadm using a temporary client
	tmpClient, err := broker.NewClient(b, password)
	if err != nil {
		return nil, fmt.Errorf("search %s: create admin client: %w", sessionID, err)
	}
	adm := kadm.NewClient(tmpClient)

	// Determine which partitions to scan
	var partitions []int32
	if len(req.Partitions) > 0 {
		partitions = req.Partitions
	} else {
		details, listErr := adm.ListTopics(appCtx, req.Topic)
		if listErr != nil {
			tmpClient.Close()
			return nil, fmt.Errorf("search %s: list topics: %w", sessionID, listErr)
		}
		td, ok := details[req.Topic]
		if !ok {
			tmpClient.Close()
			return nil, fmt.Errorf("search %s: topic %q not found", sessionID, req.Topic)
		}
		for _, p := range td.Partitions {
			partitions = append(partitions, p.Partition)
		}
	}

	// Resolve start offsets
	var startOffsets kadm.ListedOffsets
	if req.TimestampFrom != nil {
		startOffsets, err = adm.ListOffsetsAfterMilli(appCtx, *req.TimestampFrom, req.Topic)
	} else {
		startOffsets, err = adm.ListStartOffsets(appCtx, req.Topic)
	}
	if err != nil {
		tmpClient.Close()
		return nil, fmt.Errorf("search %s: list start offsets: %w", sessionID, err)
	}

	// Resolve end offsets
	var endOffsets kadm.ListedOffsets
	if req.TimestampTo != nil {
		endOffsets, err = adm.ListOffsetsAfterMilli(appCtx, *req.TimestampTo, req.Topic)
	} else {
		endOffsets, err = adm.ListEndOffsets(appCtx, req.Topic)
	}
	if err != nil {
		tmpClient.Close()
		return nil, fmt.Errorf("search %s: list end offsets: %w", sessionID, err)
	}
	tmpClient.Close()

	// Build partition offset maps and estimate total
	partitionStarts := make(map[int32]int64)
	partitionEnds := make(map[int32]int64)
	var totalEst int64

	partSet := make(map[int32]bool, len(partitions))
	for _, p := range partitions {
		partSet[p] = true
	}

	startOffsets.Each(func(l kadm.ListedOffset) {
		if l.Topic != req.Topic || !partSet[l.Partition] {
			return
		}
		partitionStarts[l.Partition] = l.Offset
	})
	endOffsets.Each(func(l kadm.ListedOffset) {
		if l.Topic != req.Topic || !partSet[l.Partition] {
			return
		}
		partitionEnds[l.Partition] = l.Offset
		start := partitionStarts[l.Partition]
		if l.Offset > start {
			totalEst += l.Offset - start
		}
	})

	// Partitions that actually have records in [start, end). Empty ones (and
	// ones whose start couldn't be resolved) are never consumed: no record
	// would ever arrive to mark them done.
	remaining := make(map[int32]int64) // partition -> end offset (exclusive)
	consumePartitions := map[string]map[int32]kgo.Offset{req.Topic: {}}
	for _, p := range partitions {
		start, okS := partitionStarts[p]
		end, okE := partitionEnds[p]
		if !okS || !okE || start < 0 || end <= start {
			continue
		}
		remaining[p] = end
		consumePartitions[req.Topic][p] = kgo.NewOffset().At(start)
	}

	sessCtx, cancel := context.WithCancel(appCtx)
	s := &SearchSession{id: sessionID, cancel: cancel}

	if len(remaining) == 0 {
		// Nothing to scan (empty topic or empty time range): finish at once.
		go func() {
			defer cancel()
			emit("search:progress:"+sessionID, SearchProgress{Done: true})
		}()
		return s, nil
	}

	// Create the consumer client
	client, err := broker.NewClient(b, password, kgo.ConsumePartitions(consumePartitions))
	if err != nil {
		cancel()
		return nil, fmt.Errorf("search %s: create client: %w", sessionID, err)
	}
	s.client = client

	go s.scanLoop(sessCtx, req, keyMatcher, valueMatcher, stream.NewRecordDecoder(reg, req.Topic), remaining, totalEst, emit)
	return s, nil
}

// idleTimeout ends a scan that stops receiving records before reaching the end
// offsets (e.g. the last offsets were transaction markers, which are never
// delivered, or the broker became unreachable) instead of spinning forever.
const idleTimeout = 10 * time.Second

func (s *SearchSession) scanLoop(
	ctx context.Context,
	req SearchRequest,
	keyMatch, valueMatch matcher,
	toMessage func(*kgo.Record) stream.KafkaMessage,
	remaining map[int32]int64, // partition -> end offset (exclusive); entries are removed when done
	totalEst int64,
	emit EmitFunc,
) {
	defer s.cancel()
	defer s.client.Close()

	var scanned int64
	var matched int
	var lastErr string
	lastRecord := time.Now()

	matchPrefix := "search:match:" + s.id
	progressPrefix := "search:progress:" + s.id

	emitProgress := func(done bool, errStr string) {
		emit(progressPrefix, SearchProgress{
			Scanned:  scanned,
			TotalEst: totalEst,
			Matched:  matched,
			Done:     done,
			Error:    errStr,
		})
	}

	// keyMatches checks the lossless raw key and, when present, its display
	// form (decoded Avro JSON or hex).
	keyMatches := func(m *stream.KafkaMessage) bool {
		return keyMatch == nil || keyMatch(m.Key) || (m.DecodedKey != "" && keyMatch(m.DecodedKey))
	}

	for {
		// Poll with a short deadline so a scan that stops receiving records
		// can be noticed (see idleTimeout).
		pollCtx, pollCancel := context.WithTimeout(ctx, time.Second)
		fetches := s.client.PollFetches(pollCtx)
		pollCancel()
		if ctx.Err() != nil { // stopped by the user
			emitProgress(true, "")
			return
		}

		fetches.EachError(func(t string, p int32, err error) {
			if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
				return
			}
			lastErr = err.Error()
			slog.Warn("search fetch error", "session", s.id, "topic", t, "partition", p, "err", err)
		})

		stop := false
		fetches.EachRecord(func(r *kgo.Record) {
			if stop {
				return
			}
			end, ok := remaining[r.Partition]
			if !ok || r.Offset >= end {
				return // partition finished, or record beyond the search range
			}
			if r.Offset+1 >= end {
				delete(remaining, r.Partition) // last offset of the range
			}
			scanned++
			lastRecord = time.Now()

			// Match on the decoded payload (Avro via Schema Registry when
			// configured; otherwise UTF-8 text or base64), not raw bytes.
			msg := toMessage(r)
			if keyMatches(&msg) && (valueMatch == nil || valueMatch(msg.Value)) {
				matched++
				emit(matchPrefix, msg)
			}

			if scanned%progressInterval == 0 {
				emitProgress(false, "")
			}
			// Limits are enforced per record: the rest of the fetch batch is skipped.
			if (req.MaxResults > 0 && matched >= req.MaxResults) || (req.MaxScan > 0 && scanned >= req.MaxScan) {
				stop = true
			}
		})

		if stop || len(remaining) == 0 {
			emitProgress(true, "")
			return
		}
		if time.Since(lastRecord) >= idleTimeout {
			msg := fmt.Sprintf("stopped: no records for %s before reaching the end of %d partition(s)", idleTimeout, len(remaining))
			if lastErr != "" {
				msg += ": " + lastErr
			}
			emitProgress(true, msg)
			return
		}
	}
}
