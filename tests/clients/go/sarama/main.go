// Sarama, the oldest of the three for Go.
package main

import (
	"context"

	"github.com/IBM/sarama"
	"velocior/clients/story"
)

var s = story.Begin("sarama", "github.com/IBM/sarama")

func must[T any](value T, err error) T {
	story.Check(err)
	return value
}

func write(numbers []int, kind sarama.CompressionCodec) {
	config := sarama.NewConfig()
	config.Producer.Compression = kind
	config.Producer.Return.Successes = true // The producer that waits for the answers asks for this.
	producer := must(sarama.NewSyncProducer([]string{s.Address}, config))
	var records []*sarama.ProducerMessage
	for _, n := range numbers {
		key, value, h := story.Record(n)
		header := []sarama.RecordHeader{{Key: []byte(h.Key), Value: h.Value}}
		records = append(records, &sarama.ProducerMessage{Topic: s.Topic, Key: sarama.ByteEncoder(key), Value: sarama.ByteEncoder(value), Headers: header})
	}
	story.Check(producer.SendMessages(records))
	story.Check(producer.Close())
}

type member struct {
	seen   *story.Seen
	number int
}

func (m member) add(r *sarama.ConsumerMessage) {
	var headers []story.Header
	for _, h := range r.Headers {
		headers = append(headers, story.Header{Key: string(h.Key), Value: h.Value})
	}
	m.seen.Add(m.number, r.Key, r.Value, headers...)
}

func (m member) Setup(sarama.ConsumerGroupSession) error { return nil }

func (m member) Cleanup(session sarama.ConsumerGroupSession) error {
	session.Commit()
	return nil
}

func (m member) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for {
		select {
		case r, open := <-claim.Messages():
			if !open {
				return nil
			}
			m.add(r)
			session.MarkMessage(r, "")
		case <-session.Context().Done():
			return nil
		}
	}
}

func join(seen *story.Seen, number int) {
	config := sarama.NewConfig()
	config.Consumer.Offsets.Initial = sarama.OffsetOldest
	config.Consumer.Return.Errors = true
	group := must(sarama.NewConsumerGroup([]string{s.Address}, s.Group, config))
	go func() {
		for err := range group.Errors() {
			story.Check(err)
		}
	}()
	for seen.Err() == nil {
		story.Check(group.Consume(seen, []string{s.Topic}, member{seen, number}))
	}
	story.Check(group.Close())
}

func main() {
	client := must(sarama.NewClient([]string{s.Address}, sarama.NewConfig()))
	admin := must(sarama.NewClusterAdminFromClient(client))
	lag := func(want int) {
		partitions := []int32{0, 1, 2, 3, 4, 5}
		positions := must(admin.ListConsumerGroupOffsets(s.Group, map[string][]int32{s.Topic: partitions}))
		behind := int64(0)
		for _, p := range partitions {
			behind += must(client.GetOffset(s.Topic, p, sarama.OffsetNewest)) - max(positions.GetBlock(s.Topic, p).Offset, 0)
		}
		if behind != int64(want) {
			story.Fail("the group is %d behind, not %d", behind, want)
		}
	}
	s.Step("make a topic")
	story.Check(admin.CreateTopic(s.Topic, &sarama.TopicDetail{NumPartitions: story.Partitions, ReplicationFactor: 1}, false))
	s.Step("write")
	write(s.Next(story.First), sarama.CompressionNone)
	for _, kind := range []sarama.CompressionCodec{sarama.CompressionGZIP, sarama.CompressionSnappy, sarama.CompressionLZ4, sarama.CompressionZSTD} {
		s.Step("write " + kind.String())
		write(s.Next(story.Each), kind)
	}
	s.Step("read in a group of two")
	story.Read(s.All(), 2, join)
	s.Step("go on where the group was")
	moment, more := story.Moment(), s.Next(story.More)
	write(more, sarama.CompressionNone)
	lag(story.More)
	story.Read(more, 1, join)
	lag(0)
	s.Step("read from a time on")
	consumer := must(sarama.NewConsumerFromClient(client))
	story.Read(more, 1, func(seen *story.Seen, number int) {
		for p := range int32(story.Partitions) {
			from := must(consumer.ConsumePartition(s.Topic, p, must(client.GetOffset(s.Topic, p, moment.UnixMilli()))))
			context.AfterFunc(seen, from.AsyncClose)
			go func() {
				for r := range from.Messages() {
					member{seen, number}.add(r)
				}
			}()
		}
		<-seen.Done()
	})
	s.Step("delete the topic")
	story.Check(admin.DeleteTopic(s.Topic))
	story.Gone(func() bool { _, there := must(admin.ListTopics())[s.Topic]; return there })
	s.Step("passed")
}
