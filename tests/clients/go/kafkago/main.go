// kafka-go of Segment.
package main

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/segmentio/kafka-go"
	"velocior/clients/story"
)

var (
	s      = story.Begin("kafka-go", "github.com/segmentio/kafka-go")
	ctx    = context.Background()
	client = &kafka.Client{Addr: kafka.TCP(s.Address), Timeout: 10 * time.Second}
)

func must[T any](value T, err error) T {
	story.Check(err)
	return value
}

func write(numbers []int, kind kafka.Compression) {
	// Its own settings keep no order: records go to the partitions in turns, not by the key, and nobody waits for an answer. Batches of one partition are
	// then stored in another order than they were written, by Kafka too.
	writer := &kafka.Writer{Addr: kafka.TCP(s.Address), Topic: s.Topic, Compression: kind, Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll}
	var records []kafka.Message
	for _, n := range numbers {
		key, value, h := story.Record(n)
		records = append(records, kafka.Message{Key: key, Value: value, Headers: []kafka.Header{{Key: h.Key, Value: h.Value}}})
	}
	story.Check(writer.WriteMessages(ctx, records...))
	story.Check(writer.Close())
}

func take(reader *kafka.Reader, seen *story.Seen, number int, confirm bool) {
	for {
		r, err := reader.FetchMessage(seen)
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			break
		}
		story.Check(err)
		var headers []story.Header
		for _, h := range r.Headers {
			headers = append(headers, story.Header(h))
		}
		seen.Add(number, r.Key, r.Value, headers...)
		if confirm {
			story.Check(reader.CommitMessages(ctx, r))
		}
	}
	story.Check(reader.Close())
}

// Nobody reads before all are there: a record that is handed over but not confirmed yet when a group is divided anew, this library hands over twice.
func group(members int) func(*story.Seen, int) {
	return func(seen *story.Seen, number int) {
		reader := kafka.NewReader(kafka.ReaderConfig{Brokers: []string{s.Address}, GroupID: s.Group, Topic: s.Topic})
		for seen.Err() == nil {
			g := must(client.DescribeGroups(ctx, &kafka.DescribeGroupsRequest{GroupIDs: []string{s.Group}})).Groups[0]
			if g.GroupState == "Stable" && len(g.Members) == members {
				break
			}
			time.Sleep(50 * time.Millisecond)
		}
		time.Sleep(500 * time.Millisecond) // The members hear of it a moment later.
		take(reader, seen, number, true)
	}
}

func main() {
	lag := func(want int) {
		partitions, ends := []int{}, []kafka.OffsetRequest{}
		for p := range story.Partitions {
			partitions, ends = append(partitions, p), append(ends, kafka.LastOffsetOf(p))
		}
		positions := must(client.OffsetFetch(ctx, &kafka.OffsetFetchRequest{GroupID: s.Group, Topics: map[string][]int{s.Topic: partitions}}))
		behind := int64(0)
		for _, end := range must(client.ListOffsets(ctx, &kafka.ListOffsetsRequest{Topics: map[string][]kafka.OffsetRequest{s.Topic: ends}})).Topics[s.Topic] {
			behind += end.LastOffset
		}
		for _, p := range positions.Topics[s.Topic] {
			behind -= max(p.CommittedOffset, 0)
		}
		if behind != int64(want) {
			story.Fail("the group is %d behind, not %d", behind, want)
		}
	}
	s.Step("make a topic")
	topic := kafka.TopicConfig{Topic: s.Topic, NumPartitions: story.Partitions, ReplicationFactor: 1}
	story.Check(must(client.CreateTopics(ctx, &kafka.CreateTopicsRequest{Topics: []kafka.TopicConfig{topic}})).Errors[s.Topic])
	s.Step("write")
	write(s.Next(story.First), 0)
	for _, kind := range []kafka.Compression{kafka.Gzip, kafka.Snappy, kafka.Lz4, kafka.Zstd} {
		s.Step("write " + kind.String())
		write(s.Next(story.Each), kind)
	}
	s.Step("read in a group of two")
	story.Read(s.All(), 2, group(2))
	s.Step("go on where the group was")
	moment, more := story.Moment(), s.Next(story.More)
	write(more, 0)
	lag(story.More)
	story.Read(more, 1, group(1))
	lag(0)
	s.Step("read from a time on")
	story.Read(more, 1, func(seen *story.Seen, number int) {
		for p := range story.Partitions {
			reader := kafka.NewReader(kafka.ReaderConfig{Brokers: []string{s.Address}, Topic: s.Topic, Partition: p})
			story.Check(reader.SetOffsetAt(ctx, moment))
			go take(reader, seen, number, false)
		}
		<-seen.Done()
	})
	s.Step("delete the topic")
	story.Check(must(client.DeleteTopics(ctx, &kafka.DeleteTopicsRequest{Topics: []string{s.Topic}})).Errors[s.Topic])
	// Asked over a connection of its own: Client.Metadata answers from a cache that a deletion does not touch.
	story.Gone(func() bool {
		return slices.ContainsFunc(must(must(kafka.Dial("tcp", s.Address)).ReadPartitions()), func(p kafka.Partition) bool { return p.Topic == s.Topic })
	})
	s.Step("passed")
}
