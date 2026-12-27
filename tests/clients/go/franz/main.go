// franz-go, all of it in Go.
package main

import (
	"context"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"velocior/clients/story"
)

var (
	s   = story.Begin("franz-go", "github.com/twmb/franz-go")
	ctx = context.Background()
)

func open(more ...kgo.Opt) *kgo.Client {
	client, err := kgo.NewClient(append(more, kgo.SeedBrokers(s.Address))...)
	story.Check(err)
	return client
}

func write(numbers []int, more ...kgo.Opt) {
	client := open(append(more, kgo.DefaultProduceTopic(s.Topic))...)
	defer client.Close()
	var records []*kgo.Record
	for _, n := range numbers {
		key, value, h := story.Record(n)
		records = append(records, &kgo.Record{Key: key, Value: value, Headers: []kgo.RecordHeader{{Key: h.Key, Value: h.Value}}})
	}
	story.Check(client.ProduceSync(ctx, records...).FirstErr())
}

func take(client *kgo.Client, seen *story.Seen, number int) {
	for seen.Err() == nil {
		fetches := client.PollRecords(seen, 1)
		if err := fetches.Err0(); seen.Err() == nil {
			story.Check(err)
		}
		fetches.EachRecord(func(r *kgo.Record) {
			var headers []story.Header
			for _, h := range r.Headers {
				headers = append(headers, story.Header(h))
			}
			seen.Add(number, r.Key, r.Value, headers...)
		})
		client.AllowRebalance()
	}
}

func member(seen *story.Seen, number int) {
	confirm := func(ctx context.Context, client *kgo.Client, _ map[string][]int32) {
		story.Check(client.CommitUncommittedOffsets(ctx))
	}
	client := open(kgo.ConsumerGroup(s.Group), kgo.ConsumeTopics(s.Topic), kgo.DisableAutoCommit(), kgo.BlockRebalanceOnPoll(), kgo.OnPartitionsRevoked(confirm))
	take(client, seen, number)
	confirm(ctx, client, nil)
	client.CloseAllowingRebalance()
}

func main() {
	admin := kadm.NewClient(open())
	lag := func(want int) {
		lags, err := admin.Lag(ctx, s.Group)
		story.Check(err)
		story.Check(lags.Error())
		if got := lags[s.Group].Lag.Total(); got != int64(want) {
			story.Fail("the group is %d behind, not %d", got, want)
		}
	}
	s.Step("make a topic")
	_, err := admin.CreateTopic(ctx, story.Partitions, 1, nil, s.Topic)
	story.Check(err)
	s.Step("write")
	write(s.Next(story.First))
	for name, kind := range map[string]kgo.CompressionCodec{
		"gzip": kgo.GzipCompression(), "snappy": kgo.SnappyCompression(), "lz4": kgo.Lz4Compression(), "zstd": kgo.ZstdCompression(),
	} {
		s.Step("write " + name)
		write(s.Next(story.Each), kgo.ProducerBatchCompression(kind))
	}
	s.Step("read in a group of two")
	story.Read(s.All(), 2, member)
	s.Step("go on where the group was")
	moment, more := story.Moment(), s.Next(story.More)
	write(more)
	lag(story.More)
	story.Read(more, 1, member)
	lag(0)
	s.Step("read from a time on")
	story.Read(more, 1, func(seen *story.Seen, number int) {
		client := open(kgo.ConsumeTopics(s.Topic), kgo.ConsumeResetOffset(kgo.NewOffset().AfterMilli(moment.UnixMilli())))
		take(client, seen, number)
		client.Close()
	})
	s.Step("delete the topic")
	_, err = admin.DeleteTopic(ctx, s.Topic)
	story.Check(err)
	story.Gone(func() bool {
		topics, err := admin.ListTopics(ctx)
		story.Check(err)
		return topics.Has(s.Topic)
	})
	s.Step("passed")
}
