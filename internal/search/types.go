package search

import "kafkalet/internal/stream"

// SearchRequest describes what and how to search in a Kafka topic.
type SearchRequest struct {
	Topic         string  `json:"topic"`
	KeyPattern    string  `json:"keyPattern"`
	ValuePattern  string  `json:"valuePattern"`
	Partitions    []int32 `json:"partitions"`    // empty = all
	TimestampFrom *int64  `json:"timestampFrom"` // unix ms, nil = earliest
	TimestampTo   *int64  `json:"timestampTo"`   // unix ms, nil = latest
	MaxResults    int     `json:"maxResults"`     // default 1000
	MaxScan       int64   `json:"maxScan"`        // default 1_000_000
	UseRegex      bool    `json:"useRegex"`
	// SessionID, when set, is used as the session ID instead of a generated
	// one. It lets the frontend subscribe to the session's events before the
	// scan starts; a short scan can otherwise finish before it subscribes.
	SessionID string `json:"sessionId,omitempty"`
}

// SearchProgress is emitted periodically during a search scan.
type SearchProgress struct {
	Scanned  int64  `json:"scanned"`
	TotalEst int64  `json:"totalEst"`
	Matched  int    `json:"matched"`
	Done     bool   `json:"done"`
	Error    string `json:"error,omitempty"`
}

// SearchMatch is emitted for each message that matches the search pattern.
// It is the same payload live streams emit, so keys/values, their encodings
// and Schema Registry decode errors are reported identically.
type SearchMatch = stream.KafkaMessage

// Header is a single Kafka record header.
type Header = stream.Header
