package broker

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"kafkalet/internal/profile"
)

// PartitionMetadata describes a single partition's replication state.
type PartitionMetadata struct {
	Partition int32   `json:"partition"`
	Leader    int32   `json:"leader"` // -1 = offline (no leader)
	Replicas  []int32 `json:"replicas"`
	ISR       []int32 `json:"isr"`
	Error     string  `json:"error,omitempty"` // partition-level metadata error, e.g. LEADER_NOT_AVAILABLE
}

// partitionOffline reports whether a partition currently has no leader.
// Metadata returns such partitions with LEADER_NOT_AVAILABLE and leader -1.
func partitionOffline(p kadm.PartitionDetail) bool {
	return p.Leader < 0 || errors.Is(p.Err, kerr.LeaderNotAvailable)
}

// TopicMetadata is the full partition layout for a topic.
type TopicMetadata struct {
	Name       string              `json:"name"`
	Partitions []PartitionMetadata `json:"partitions"`
}

// PartitionLag is the lag for one partition in a consumer group.
type PartitionLag struct {
	Partition    int32 `json:"partition"`
	CommitOffset int64 `json:"commitOffset"`
	LogEndOffset int64 `json:"logEndOffset"`
	Lag          int64 `json:"lag"`
}

// GroupLag aggregates lag for a consumer group on a topic.
type GroupLag struct {
	GroupID    string         `json:"groupId"`
	Topic      string         `json:"topic"`
	TotalLag   int64          `json:"totalLag"`
	Partitions []PartitionLag `json:"partitions"`
}

// TopicMessageCount represents the message count for a topic.
type TopicMessageCount struct {
	Topic      string            `json:"topic"`
	Total      int64             `json:"total"`
	Partitions []PartitionCount  `json:"partitions"`
}

// PartitionCount is the message count for one partition.
type PartitionCount struct {
	Partition int32 `json:"partition"`
	Count     int64 `json:"count"`
}

// CountTopicMessagesOptions contains options for message counting.
type CountTopicMessagesOptions struct {
	AvailableOnly bool `json:"availableOnly"` // If true, returns endOffset - startOffset; otherwise returns endOffset
}

// CountTopicMessages returns the total message count and per-partition counts for a topic.
func CountTopicMessages(ctx context.Context, client *kgo.Client, topic string, opts CountTopicMessagesOptions) (TopicMessageCount, error) {
	adm := kadm.NewClient(client)

	endOffsets, err := adm.ListEndOffsets(ctx, topic)
	if err != nil {
		return TopicMessageCount{}, fmt.Errorf("list end offsets: %w", err)
	}

	result := TopicMessageCount{
		Topic:      topic,
		Partitions: make([]PartitionCount, 0),
	}

	topicEndOffsets, ok := endOffsets[topic]
	if !ok {
		return result, nil
	}

	if opts.AvailableOnly {
		startOffsets, err := adm.ListStartOffsets(ctx, topic)
		if err != nil {
			return TopicMessageCount{}, fmt.Errorf("list start offsets: %w", err)
		}

		topicStartOffsets, ok := startOffsets[topic]
		if !ok {
			return result, nil
		}

		for partition, endOffset := range topicEndOffsets {
			if endOffset.Err != nil {
				continue
			}
			startOffset, exists := topicStartOffsets[partition]
			if !exists || startOffset.Err != nil {
				continue
			}

			count := endOffset.Offset - startOffset.Offset
			if count < 0 {
				count = 0
			}

			pc := PartitionCount{
				Partition: partition,
				Count:     count,
			}
			result.Partitions = append(result.Partitions, pc)
			result.Total += count
		}
	} else {
		for partition, endOffset := range topicEndOffsets {
			if endOffset.Err != nil {
				continue
			}
			pc := PartitionCount{
				Partition: partition,
				Count:     endOffset.Offset,
			}
			result.Partitions = append(result.Partitions, pc)
			result.Total += endOffset.Offset
		}
	}

	sort.Slice(result.Partitions, func(i, j int) bool {
		return result.Partitions[i].Partition < result.Partitions[j].Partition
	})

	return result, nil
}

// Topic is a Kafka topic with basic metadata returned to the frontend.
type Topic struct {
	Name       string `json:"name"`
	Partitions int    `json:"partitions"`
}

// TestConnection verifies broker reachability via an ApiVersions request.
// Uses its own short-lived client with a dedicated timeout.
func TestConnection(ctx context.Context, b profile.Broker, password string) error {
	ctx, cancel := context.WithTimeout(ctx, TimeoutConnection)
	defer cancel()

	client, err := NewClient(b, password)
	if err != nil {
		return fmt.Errorf("create client: %w", err)
	}
	defer client.Close()

	adm := kadm.NewClient(client)
	_, err = adm.ApiVersions(ctx)
	if err != nil {
		return classifyConnectError(err)
	}
	return nil
}

// classifyConnectError labels a connection failure by its cause, so a wrong
// password is not reported as "broker unreachable". The original error is kept.
func classifyConnectError(err error) error {
	msg := strings.ToLower(err.Error())
	var certErr *tls.CertificateVerificationError
	var unknownCA x509.UnknownAuthorityError
	var hostErr x509.HostnameError
	switch {
	case errors.Is(err, kerr.SaslAuthenticationFailed),
		errors.Is(err, kerr.UnsupportedSaslMechanism),
		errors.Is(err, kerr.IllegalSaslState),
		strings.Contains(msg, "is sasl missing"): // franz-go: broker closed the connection, SASL required
		return fmt.Errorf("authentication failed: %w", err)
	case errors.As(err, &certErr), errors.As(err, &unknownCA), errors.As(err, &hostErr),
		strings.Contains(msg, "tls: "), strings.Contains(msg, "x509: "),
		strings.Contains(msg, "is tls misconfigured"), strings.Contains(msg, "tls alert record"):
		return fmt.Errorf("TLS problem: %w", err)
	default:
		return fmt.Errorf("broker unreachable: %w", err)
	}
}

// ListTopics fetches all topics with their partition counts.
func ListTopics(ctx context.Context, client *kgo.Client) ([]Topic, error) {
	adm := kadm.NewClient(client)
	details, err := adm.ListTopics(ctx)
	if err != nil {
		return nil, fmt.Errorf("list topics: %w", err)
	}

	topics := make([]Topic, 0, len(details))
	for _, td := range details {
		if td.Err != nil {
			continue
		}
		topics = append(topics, Topic{
			Name:       td.Topic,
			Partitions: len(td.Partitions),
		})
	}

	sort.Slice(topics, func(i, j int) bool {
		return topics[i].Name < topics[j].Name
	})
	return topics, nil
}

// GetTopicMetadata returns partition details (leader, replicas, ISR) for a topic.
func GetTopicMetadata(ctx context.Context, client *kgo.Client, topic string) (TopicMetadata, error) {
	adm := kadm.NewClient(client)
	details, err := adm.ListTopics(ctx, topic)
	if err != nil {
		return TopicMetadata{}, fmt.Errorf("list topics: %w", err)
	}

	td, ok := details[topic]
	if !ok {
		return TopicMetadata{}, fmt.Errorf("topic %q not found", topic)
	}
	if td.Err != nil {
		return TopicMetadata{}, fmt.Errorf("topic %q: %w", topic, td.Err)
	}

	meta := TopicMetadata{Name: topic, Partitions: make([]PartitionMetadata, 0, len(td.Partitions))}
	// Partitions with an error are kept: LEADER_NOT_AVAILABLE is exactly how
	// metadata reports an offline partition (leader -1).
	for _, p := range td.Partitions {
		pm := PartitionMetadata{
			Partition: p.Partition,
			Leader:    p.Leader,
			Replicas:  p.Replicas,
			ISR:       p.ISR,
		}
		if partitionOffline(p) {
			pm.Leader = -1
		}
		if p.Err != nil {
			pm.Error = p.Err.Error()
		}
		meta.Partitions = append(meta.Partitions, pm)
	}
	sort.Slice(meta.Partitions, func(i, j int) bool {
		return meta.Partitions[i].Partition < meta.Partitions[j].Partition
	})
	return meta, nil
}

// ListConsumerGroupsForTopic returns lag metrics for all groups that have
// committed offsets for the given topic.
func ListConsumerGroupsForTopic(ctx context.Context, client *kgo.Client, topic string) ([]GroupLag, error) {
	adm := kadm.NewClient(client)

	listedGroups, err := adm.ListGroups(ctx)
	if err != nil {
		return nil, fmt.Errorf("list groups: %w", err)
	}

	endOffsets, err := adm.ListEndOffsets(ctx, topic)
	if err != nil {
		return nil, fmt.Errorf("list end offsets: %w", err)
	}

	var result []GroupLag
	for _, g := range listedGroups {
		committed, fetchErr := adm.FetchOffsets(ctx, g.Group)
		if fetchErr != nil {
			continue
		}
		topicOffsets := committed[topic]
		if len(topicOffsets) == 0 {
			continue
		}

		gl := GroupLag{GroupID: g.Group, Topic: topic}
		for partition, offResp := range topicOffsets {
			if offResp.Err != nil {
				continue
			}
			endOff, _ := endOffsets.Lookup(topic, partition)
			commitAt := offResp.At
			lag := endOff.Offset - commitAt
			if lag < 0 {
				lag = 0
			}
			gl.Partitions = append(gl.Partitions, PartitionLag{
				Partition:    partition,
				CommitOffset: commitAt,
				LogEndOffset: endOff.Offset,
				Lag:          lag,
			})
			gl.TotalLag += lag
		}
		if len(gl.Partitions) > 0 {
			sort.Slice(gl.Partitions, func(i, j int) bool {
				return gl.Partitions[i].Partition < gl.Partitions[j].Partition
			})
			result = append(result, gl)
		}
	}
	sort.Slice(result, func(i, j int) bool {
		return result[i].GroupID < result[j].GroupID
	})
	return result, nil
}

// ResetConsumerGroup commits new offsets for a consumer group on a topic,
// effectively resetting where the group will read from.
//
// offset values:
//   - "earliest" — reset to the oldest available offset (log start)
//   - "latest"   — reset to the newest offset (log end, consume only future messages)
//   - numeric string (milliseconds since epoch) — seek to first offset at or after that time
func ResetConsumerGroup(ctx context.Context, client *kgo.Client, topic, groupID, offset string) error {
	adm := kadm.NewClient(client)

	var (
		listed kadm.ListedOffsets
		err    error
	)
	switch offset {
	case "earliest":
		listed, err = adm.ListStartOffsets(ctx, topic)
	case "latest":
		listed, err = adm.ListEndOffsets(ctx, topic)
	default:
		ms, parseErr := strconv.ParseInt(offset, 10, 64)
		if parseErr != nil {
			return fmt.Errorf("invalid offset %q: expected earliest, latest, or unix milliseconds", offset)
		}
		listed, err = adm.ListOffsetsAfterMilli(ctx, ms, topic)
	}
	if err != nil {
		return fmt.Errorf("list offsets: %w", err)
	}

	offsets := make(kadm.Offsets)
	listed.Each(func(l kadm.ListedOffset) {
		if l.Err != nil || l.Topic != topic {
			return
		}
		offsets.AddOffset(l.Topic, l.Partition, l.Offset, -1)
	})

	if len(offsets) == 0 {
		return fmt.Errorf("no partitions found for topic %q", topic)
	}

	// The broker rejects offset commits from outside an active group with
	// UNKNOWN_MEMBER_ID, which says nothing useful. Check first.
	if err := requireInactiveGroup(ctx, adm, groupID); err != nil {
		return err
	}

	resp, err := adm.CommitOffsets(ctx, groupID, offsets)
	if err != nil {
		return fmt.Errorf("commit offsets: %w", err)
	}
	if err := resp.Error(); err != nil {
		if errors.Is(err, kerr.UnknownMemberID) || errors.Is(err, kerr.RebalanceInProgress) {
			return fmt.Errorf("group %q became active (a consumer joined); stop its consumers and retry: %w", groupID, err)
		}
		return err
	}
	return nil
}

// requireInactiveGroup returns a clear error if the group has active members.
func requireInactiveGroup(ctx context.Context, adm *kadm.Client, groupID string) error {
	described, err := adm.DescribeGroups(ctx, groupID)
	if err != nil {
		return fmt.Errorf("describe group: %w", err)
	}
	g, ok := described[groupID]
	if !ok || g.Err != nil {
		return nil // let the commit report it
	}
	if n := len(g.Members); n > 0 {
		return fmt.Errorf("group %q has %d active member(s) (state %s): stop its consumers before resetting offsets", groupID, n, g.State)
	}
	return nil
}

// BrokerInfo summarises a single Kafka broker node.
type BrokerInfo struct {
	NodeID       int32  `json:"nodeId"`
	Host         string `json:"host"`
	Port         int32  `json:"port"`
	IsController bool   `json:"isController"`
}

// ClusterInfo is the high-level view of a Kafka cluster.
type ClusterInfo struct {
	ClusterID    string       `json:"clusterId"`
	ControllerID int32        `json:"controllerId"`
	Brokers      []BrokerInfo `json:"brokers"`
}

// GetClusterInfo fetches the cluster ID, controller, and broker list.
func GetClusterInfo(ctx context.Context, client *kgo.Client) (ClusterInfo, error) {
	adm := kadm.NewClient(client)
	meta, err := adm.BrokerMetadata(ctx)
	if err != nil {
		return ClusterInfo{}, fmt.Errorf("broker metadata: %w", err)
	}

	controller := meta.Controller
	if leader, ok := kraftQuorumLeader(ctx, client); ok {
		controller = leader
	}

	info := ClusterInfo{
		ClusterID:    meta.Cluster,
		ControllerID: controller,
		Brokers:      make([]BrokerInfo, 0, len(meta.Brokers)),
	}
	for _, br := range meta.Brokers {
		info.Brokers = append(info.Brokers, BrokerInfo{
			NodeID:       br.NodeID,
			Host:         br.Host,
			Port:         br.Port,
			IsController: br.NodeID == controller,
		})
	}
	sort.Slice(info.Brokers, func(i, j int) bool {
		return info.Brokers[i].NodeID < info.Brokers[j].NodeID
	})
	return info, nil
}

// kraftQuorumLeader returns the active KRaft controller: the leader of the
// __cluster_metadata partition, from DescribeQuorum. Under KRaft the
// "controller" in a Metadata response is just some live broker, so it can't be
// used. ok is false on ZooKeeper clusters, old brokers or any error; the
// caller then falls back to the Metadata answer. With dedicated controller
// nodes the leader is not one of the brokers listed.
func kraftQuorumLeader(ctx context.Context, client *kgo.Client) (int32, bool) {
	req := kmsg.NewPtrDescribeQuorumRequest()
	topic := kmsg.NewDescribeQuorumRequestTopic()
	topic.Topic = "__cluster_metadata"
	part := kmsg.NewDescribeQuorumRequestTopicPartition()
	part.Partition = 0
	topic.Partitions = append(topic.Partitions, part)
	req.Topics = append(req.Topics, topic)

	resp, err := req.RequestWith(ctx, client)
	if err != nil || resp.ErrorCode != 0 {
		return 0, false
	}
	for _, t := range resp.Topics {
		for _, p := range t.Partitions {
			if p.ErrorCode == 0 && p.LeaderID >= 0 {
				return p.LeaderID, true
			}
		}
	}
	return 0, false
}

// ClusterStats holds aggregate health metrics for a Kafka cluster.
type ClusterStats struct {
	BrokerCount               int `json:"brokerCount"`
	TopicCount                int `json:"topicCount"`
	TotalPartitions           int `json:"totalPartitions"`
	UnderReplicatedPartitions int `json:"underReplicatedPartitions"`
	OfflinePartitions         int `json:"offlinePartitions"`
}

// GetClusterStats returns broker/topic/partition counts plus URP and offline partition counts.
func GetClusterStats(ctx context.Context, client *kgo.Client) (ClusterStats, error) {
	adm := kadm.NewClient(client)

	meta, err := adm.BrokerMetadata(ctx)
	if err != nil {
		return ClusterStats{}, fmt.Errorf("broker metadata: %w", err)
	}

	details, err := adm.ListTopics(ctx)
	if err != nil {
		return ClusterStats{}, fmt.Errorf("list topics: %w", err)
	}

	var stats ClusterStats
	stats.BrokerCount = len(meta.Brokers)
	for _, td := range details {
		if td.Err != nil {
			continue
		}
		stats.TopicCount++
		// Partitions with an error are counted, not skipped: an offline
		// partition comes back as LEADER_NOT_AVAILABLE with leader -1.
		for _, p := range td.Partitions {
			stats.TotalPartitions++
			switch {
			case partitionOffline(p):
				stats.OfflinePartitions++
			case len(p.ISR) < len(p.Replicas) || errors.Is(p.Err, kerr.ReplicaNotAvailable):
				stats.UnderReplicatedPartitions++
			}
		}
	}
	return stats, nil
}

// GroupSummary is a compact representation of a consumer group for list views.
type GroupSummary struct {
	GroupID  string `json:"groupId"`
	State    string `json:"state"`
	TotalLag int64  `json:"totalLag"`
}

// GroupDetail contains full lag breakdown for a consumer group across all topics.
type GroupDetail struct {
	GroupID string     `json:"groupId"`
	State   string     `json:"state"`
	Topics  []GroupLag `json:"topics"`
}

// ListAllConsumerGroups returns all consumer groups with their state and total lag.
func ListAllConsumerGroups(ctx context.Context, client *kgo.Client) ([]GroupSummary, error) {
	adm := kadm.NewClient(client)

	listedGroups, err := adm.ListGroups(ctx)
	if err != nil {
		return nil, fmt.Errorf("list groups: %w", err)
	}

	groupIDs := make([]string, 0, len(listedGroups))
	for _, g := range listedGroups {
		groupIDs = append(groupIDs, g.Group)
	}

	described, err := adm.DescribeGroups(ctx, groupIDs...)
	if err != nil {
		return nil, fmt.Errorf("describe groups: %w", err)
	}

	stateMap := make(map[string]string, len(described))
	for _, dg := range described {
		stateMap[dg.Group] = dg.State
	}

	endOffsets, err := adm.ListEndOffsets(ctx)
	if err != nil {
		return nil, fmt.Errorf("list end offsets: %w", err)
	}

	result := make([]GroupSummary, 0, len(listedGroups))
	for _, g := range listedGroups {
		committed, fetchErr := adm.FetchOffsets(ctx, g.Group)
		var totalLag int64
		if fetchErr == nil {
			committed.Each(func(o kadm.OffsetResponse) {
				if o.Err != nil {
					return
				}
				endOff, _ := endOffsets.Lookup(o.Topic, o.Partition)
				lag := endOff.Offset - o.At
				if lag > 0 {
					totalLag += lag
				}
			})
		}
		result = append(result, GroupSummary{
			GroupID:  g.Group,
			State:    stateMap[g.Group],
			TotalLag: totalLag,
		})
	}
	sort.Slice(result, func(i, j int) bool {
		return result[i].GroupID < result[j].GroupID
	})
	return result, nil
}

// GetConsumerGroupDetail returns per-topic/per-partition lag for a single consumer group.
func GetConsumerGroupDetail(ctx context.Context, client *kgo.Client, groupID string) (GroupDetail, error) {
	adm := kadm.NewClient(client)

	described, err := adm.DescribeGroups(ctx, groupID)
	if err != nil {
		return GroupDetail{}, fmt.Errorf("describe group: %w", err)
	}
	dg, ok := described[groupID]
	if !ok {
		return GroupDetail{}, fmt.Errorf("group %q not found", groupID)
	}

	committed, err := adm.FetchOffsets(ctx, groupID)
	if err != nil {
		return GroupDetail{}, fmt.Errorf("fetch offsets: %w", err)
	}

	// collect topics from committed offsets
	topicSet := make(map[string]bool)
	committed.Each(func(o kadm.OffsetResponse) {
		topicSet[o.Topic] = true
	})
	topics := make([]string, 0, len(topicSet))
	for t := range topicSet {
		topics = append(topics, t)
	}

	endOffsets, err := adm.ListEndOffsets(ctx, topics...)
	if err != nil {
		return GroupDetail{}, fmt.Errorf("list end offsets: %w", err)
	}

	topicLags := make(map[string]*GroupLag)
	committed.Each(func(o kadm.OffsetResponse) {
		if o.Err != nil {
			return
		}
		endOff, _ := endOffsets.Lookup(o.Topic, o.Partition)
		lag := max(endOff.Offset-o.At, 0)
		gl, exists := topicLags[o.Topic]
		if !exists {
			gl = &GroupLag{GroupID: groupID, Topic: o.Topic}
			topicLags[o.Topic] = gl
		}
		gl.Partitions = append(gl.Partitions, PartitionLag{
			Partition:    o.Partition,
			CommitOffset: o.At,
			LogEndOffset: endOff.Offset,
			Lag:          lag,
		})
		gl.TotalLag += lag
	})

	detail := GroupDetail{GroupID: groupID, State: dg.State, Topics: make([]GroupLag, 0, len(topicLags))}
	for _, gl := range topicLags {
		sort.Slice(gl.Partitions, func(i, j int) bool {
			return gl.Partitions[i].Partition < gl.Partitions[j].Partition
		})
		detail.Topics = append(detail.Topics, *gl)
	}
	sort.Slice(detail.Topics, func(i, j int) bool {
		return detail.Topics[i].Topic < detail.Topics[j].Topic
	})
	return detail, nil
}

// CreateTopicRequest holds parameters for creating a new Kafka topic.
type CreateTopicRequest struct {
	Name              string `json:"name"`
	Partitions        int32  `json:"partitions"`
	ReplicationFactor int16  `json:"replicationFactor"`
}

// CreateTopic creates a new Kafka topic.
func CreateTopic(ctx context.Context, client *kgo.Client, req CreateTopicRequest) error {
	adm := kadm.NewClient(client)
	resp, err := adm.CreateTopics(ctx, req.Partitions, req.ReplicationFactor, nil, req.Name)
	if err != nil {
		return fmt.Errorf("create topic: %w", err)
	}
	return resp.Error()
}

// DeleteTopic deletes a Kafka topic by name.
func DeleteTopic(ctx context.Context, client *kgo.Client, name string) error {
	adm := kadm.NewClient(client)
	resp, err := adm.DeleteTopics(ctx, name)
	if err != nil {
		return fmt.Errorf("delete topic: %w", err)
	}
	return resp.Error()
}

// WaitForTopicListed polls ListTopics until the topic is listed (present=true)
// or gone (present=false), and returns that list. Under KRaft, brokers apply
// create/delete asynchronously, so a listing fetched straight after the admin
// call can still show the old state. Gives up after timeout and returns the
// last listing together with an error.
func WaitForTopicListed(ctx context.Context, client *kgo.Client, name string, present bool, timeout time.Duration) ([]Topic, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	var last []Topic
	for {
		topics, err := ListTopics(ctx, client)
		if err == nil {
			last = topics
			listed := slices.ContainsFunc(topics, func(t Topic) bool { return t.Name == name })
			if listed == present {
				return topics, nil
			}
		}
		select {
		case <-ctx.Done():
			return last, fmt.Errorf("topic %q not yet visible in metadata: %w", name, ctx.Err())
		case <-time.After(200 * time.Millisecond):
		}
	}
}

// TopicConfigEntry represents a single topic configuration entry.
type TopicConfigEntry struct {
	Name  string `json:"name"`
	Value string `json:"value"`
	// IsDefault: not set on the topic itself (inherited from the broker or
	// Kafka's default). Only "topic" entries are overrides.
	IsDefault bool `json:"isDefault"`
	// ReadOnly as reported by the broker.
	ReadOnly bool `json:"readOnly"`
	// Sensitive values are never returned by the broker (Value is empty).
	Sensitive bool `json:"sensitive"`
	// Source: "topic" (override on this topic), "broker" (dynamic per-broker
	// config), "cluster" (dynamic cluster-wide broker default),
	// "static-broker" (server.properties), "default" (Kafka's built-in
	// default) or "unknown".
	Source string `json:"source"`
}

// configSourceName maps the wire ConfigSource to TopicConfigEntry.Source.
func configSourceName(s kmsg.ConfigSource) string {
	switch s {
	case kmsg.ConfigSourceDynamicTopicConfig:
		return "topic"
	case kmsg.ConfigSourceDynamicBrokerConfig:
		return "broker"
	case kmsg.ConfigSourceDynamicDefaultBrokerConfig:
		return "cluster"
	case kmsg.ConfigSourceStaticBrokerConfig:
		return "static-broker"
	case kmsg.ConfigSourceDefaultConfig:
		return "default"
	default:
		return "unknown"
	}
}

// GetTopicConfig returns the configuration entries for a topic. It sends a
// raw DescribeConfigs request because kadm drops the ReadOnly flag.
func GetTopicConfig(ctx context.Context, client *kgo.Client, topic string) ([]TopicConfigEntry, error) {
	req := kmsg.NewPtrDescribeConfigsRequest()
	res := kmsg.NewDescribeConfigsRequestResource()
	res.ResourceType = kmsg.ConfigResourceTypeTopic
	res.ResourceName = topic
	req.Resources = append(req.Resources, res)

	resp, err := req.RequestWith(ctx, client)
	if err != nil {
		return nil, fmt.Errorf("describe topic configs: %w", err)
	}

	var entries []TopicConfigEntry
	for _, rc := range resp.Resources {
		if err := kerr.ErrorForCode(rc.ErrorCode); err != nil {
			if rc.ErrorMessage != nil && *rc.ErrorMessage != "" {
				return nil, fmt.Errorf("topic %q config: %w: %s", topic, err, *rc.ErrorMessage)
			}
			return nil, fmt.Errorf("topic %q config: %w", topic, err)
		}
		for _, cfg := range rc.Configs {
			val := ""
			if cfg.Value != nil {
				val = *cfg.Value
			}
			entries = append(entries, TopicConfigEntry{
				Name:      cfg.Name,
				Value:     val,
				IsDefault: cfg.Source != kmsg.ConfigSourceDynamicTopicConfig,
				ReadOnly:  cfg.ReadOnly,
				Sensitive: cfg.IsSensitive,
				Source:    configSourceName(cfg.Source),
			})
		}
	}
	sort.Slice(entries, func(i, j int) bool {
		return entries[i].Name < entries[j].Name
	})
	return entries, nil
}

// AlterTopicConfig updates a single configuration key for a topic.
func AlterTopicConfig(ctx context.Context, client *kgo.Client, topic, key, value string) error {
	adm := kadm.NewClient(client)
	resp, err := adm.AlterTopicConfigs(ctx, []kadm.AlterConfig{{Name: key, Value: &value}}, topic)
	if err != nil {
		return fmt.Errorf("alter topic config: %w", err)
	}
	// On only errors if the topic is missing from the response; the broker's
	// verdict (invalid value, unknown key, authorization) is in r.Err.
	r, err := resp.On(topic, nil)
	if err != nil {
		return fmt.Errorf("alter topic config: %w", err)
	}
	if r.Err != nil {
		if r.ErrMessage != "" {
			return fmt.Errorf("alter topic config %s=%s: %w: %s", key, value, r.Err, r.ErrMessage)
		}
		return fmt.Errorf("alter topic config %s=%s: %w", key, value, r.Err)
	}
	return nil
}

// GroupMemberInfo describes a single member of a consumer group.
type GroupMemberInfo struct {
	MemberID   string   `json:"memberId"`
	ClientID   string   `json:"clientId"`
	ClientHost string   `json:"clientHost"`
	Topics     []string `json:"topics"`
}

// DescribeConsumerGroupMembers returns the members of a consumer group with their assigned topics.
func DescribeConsumerGroupMembers(ctx context.Context, client *kgo.Client, groupID string) ([]GroupMemberInfo, error) {
	adm := kadm.NewClient(client)
	described, err := adm.DescribeGroups(ctx, groupID)
	if err != nil {
		return nil, fmt.Errorf("describe group: %w", err)
	}
	dg, ok := described[groupID]
	if !ok {
		return nil, fmt.Errorf("group %q not found", groupID)
	}

	members := make([]GroupMemberInfo, 0, len(dg.Members))
	for _, m := range dg.Members {
		topicSet := make(map[string]bool)
		if assigned, ok := m.Assigned.AsConsumer(); ok {
			for _, t := range assigned.Topics {
				topicSet[t.Topic] = true
			}
		}
		topics := make([]string, 0, len(topicSet))
		for t := range topicSet {
			topics = append(topics, t)
		}
		sort.Strings(topics)
		members = append(members, GroupMemberInfo{
			MemberID:   m.MemberID,
			ClientID:   m.ClientID,
			ClientHost: m.ClientHost,
			Topics:     topics,
		})
	}
	sort.Slice(members, func(i, j int) bool {
		return members[i].ClientID < members[j].ClientID
	})
	return members, nil
}

// DeleteConsumerGroup deletes a consumer group from the cluster.
func DeleteConsumerGroup(ctx context.Context, client *kgo.Client, groupID string) error {
	adm := kadm.NewClient(client)
	resp, err := adm.DeleteGroups(ctx, groupID)
	if err != nil {
		return fmt.Errorf("delete group: %w", err)
	}
	if r, ok := resp[groupID]; ok && r.Err != nil {
		return fmt.Errorf("delete group %q: %w", groupID, r.Err)
	}
	return nil
}

// GetOffsetsAtTimestamp resolves, for each partition of a topic, the first
// offset whose timestamp is at or after the given Unix millisecond value.
func GetOffsetsAtTimestamp(ctx context.Context, client *kgo.Client, topic string, timestampMs int64) (map[int32]int64, error) {
	adm := kadm.NewClient(client)
	listed, err := adm.ListOffsetsAfterMilli(ctx, timestampMs, topic)
	if err != nil {
		return nil, fmt.Errorf("list offsets after milli: %w", err)
	}

	result := make(map[int32]int64)
	listed.Each(func(l kadm.ListedOffset) {
		if l.Err != nil || l.Topic != topic || l.Offset < 0 {
			return
		}
		result[l.Partition] = l.Offset
	})
	if len(result) == 0 {
		return nil, fmt.Errorf("no offsets found for topic %q at timestamp %d ms", topic, timestampMs)
	}
	return result, nil
}
