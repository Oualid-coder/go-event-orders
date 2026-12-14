package kafka

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/Oualid-coder/go-event-orders/internal/events"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// ReplayGroup is the consumer group under which replay progress is stored:
// a message replayed once is not replayed again by the next run.
const ReplayGroup = "dlq-replayer"

// ReplayDLQ republishes the messages of a topic's dead-letter topic to the
// topic they came from, then records its progress. It replays what is in the
// dead-letter topic when it starts and returns the number of messages
// republished. limit caps that number; zero means no limit.
//
// Replaying is safe to repeat: consumers deduplicate on event_id, so a
// message that had actually been processed is ignored.
func ReplayDLQ(ctx context.Context, brokers []string, topic string, limit int) (replayed int, err error) {
	dlqTopic := events.DLQTopic(topic)

	adminClient, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		return 0, fmt.Errorf("create kafka client: %w", err)
	}
	defer adminClient.Close()
	admin := kadm.NewClient(adminClient)

	plan, err := planReplay(ctx, admin, dlqTopic)
	if err != nil {
		return 0, err
	}
	if len(plan.next) == 0 {
		return 0, nil
	}

	positions := make(map[int32]kgo.Offset, len(plan.next))
	for partition, offset := range plan.next {
		positions[partition] = kgo.NewOffset().At(offset)
	}
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ClientID(ReplayGroup),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{dlqTopic: positions}),
		kgo.RecordPartitioner(kgo.StickyKeyPartitioner(nil)),
	)
	if err != nil {
		return 0, fmt.Errorf("create kafka client: %w", err)
	}
	defer client.Close()

	// Progress is committed even when the replay stops on an error, so that
	// the messages already republished are not replayed twice.
	defer func() {
		if commitErr := plan.commit(context.WithoutCancel(ctx), admin, dlqTopic); commitErr != nil {
			err = errors.Join(err, commitErr)
		}
	}()

	return plan.republish(ctx, client, topic, limit)
}

// replayPlan tracks, per partition of a dead-letter topic, the offset of the
// next message to replay and the offset at which the replay stops.
type replayPlan struct {
	next map[int32]int64
	end  map[int32]int64
}

// planReplay computes what is left to replay: from the progress committed by
// the previous run (or the start of the partition) up to the current end.
func planReplay(ctx context.Context, admin *kadm.Client, dlqTopic string) (replayPlan, error) {
	plan := replayPlan{next: make(map[int32]int64), end: make(map[int32]int64)}

	ends, err := admin.ListEndOffsets(ctx, dlqTopic)
	if err == nil {
		err = ends.Error()
	}
	if err != nil {
		return plan, fmt.Errorf("list end offsets of %s: %w", dlqTopic, err)
	}
	starts, err := admin.ListStartOffsets(ctx, dlqTopic)
	if err != nil {
		return plan, fmt.Errorf("list start offsets of %s: %w", dlqTopic, err)
	}
	committed, err := admin.FetchOffsetsForTopics(ctx, ReplayGroup, dlqTopic)
	if err != nil {
		return plan, fmt.Errorf("fetch replay progress: %w", err)
	}

	ends.Each(func(end kadm.ListedOffset) {
		from := int64(0)
		if start, ok := starts.Lookup(dlqTopic, end.Partition); ok {
			from = start.Offset
		}
		if progress, ok := committed.Lookup(dlqTopic, end.Partition); ok && progress.At > from {
			from = progress.At
		}
		if from < end.Offset {
			plan.next[end.Partition], plan.end[end.Partition] = from, end.Offset
		}
	})
	return plan, nil
}

// republish copies the planned messages back to their topic, advancing the
// plan as it goes.
func (p replayPlan) republish(ctx context.Context, client *kgo.Client, topic string, limit int) (replayed int, err error) {
	for p.pending() && (limit == 0 || replayed < limit) {
		fetches := client.PollFetches(ctx)
		if err := fetches.Err(); err != nil {
			return replayed, fmt.Errorf("read %s: %w", events.DLQTopic(topic), err)
		}
		for _, record := range fetches.Records() {
			if record.Offset >= p.end[record.Partition] || (limit != 0 && replayed >= limit) {
				continue
			}
			if err := client.ProduceSync(ctx, replayRecord(record, topic)).FirstErr(); err != nil {
				return replayed, fmt.Errorf("republish to %s: %w", topic, err)
			}
			p.next[record.Partition] = record.Offset + 1
			replayed++
		}
	}
	return replayed, nil
}

func (p replayPlan) pending() bool {
	for partition, offset := range p.next {
		if offset < p.end[partition] {
			return true
		}
	}
	return false
}

func (p replayPlan) commit(ctx context.Context, admin *kadm.Client, dlqTopic string) error {
	offsets := make(kadm.Offsets)
	for partition, offset := range p.next {
		offsets.AddOffset(dlqTopic, partition, offset, -1)
	}
	responses, err := admin.CommitOffsets(ctx, ReplayGroup, offsets)
	if err == nil {
		err = responses.Error()
	}
	if err != nil {
		return fmt.Errorf("commit replay progress: %w", err)
	}
	return nil
}

// replayRecord rebuilds the original message: same key and value, original
// headers (trace context included) without the dead-letter metadata.
func replayRecord(dead *kgo.Record, fallbackTopic string) *kgo.Record {
	record := &kgo.Record{Topic: fallbackTopic, Key: dead.Key, Value: dead.Value}
	for _, h := range dead.Headers {
		if h.Key == HeaderDLQOriginalTopic && len(h.Value) > 0 {
			record.Topic = string(h.Value)
		}
		if !strings.HasPrefix(h.Key, HeaderDLQPrefix) {
			record.Headers = append(record.Headers, h)
		}
	}
	return record
}
