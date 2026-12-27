// Confluent.Kafka for .NET, which is librdkafka in C underneath.
using System.Text;
using Confluent.Kafka;
using Confluent.Kafka.Admin;

const int Partitions = 6, First = 5000, Each = 500, More = 100;
const string Topic = "clients.dotnet", Group = "clients.dotnet.readers";
var ten = TimeSpan.FromSeconds(10);
var address = args[0];
var written = 0;

Range Next(int count) { written += count; return (written - count)..written; }

void Write(Range numbers, CompressionType? kind = null)
{
    using var producer = new ProducerBuilder<string, string>(new ProducerConfig { BootstrapServers = address, CompressionType = kind }).Build();
    Error? failed = null;
    for (var n = numbers.Start.Value; n < numbers.End.Value; n++)
    {
        var headers = new Headers { { "number", Encoding.UTF8.GetBytes($"{n}") } };
        producer.Produce(Topic, new() { Key = $"key-{n % 97}", Value = $"value {n}", Headers = headers }, report => failed = report.Error.IsError ? report.Error : failed);
    }
    if (producer.Flush(3 * ten) != 0 || failed != null) throw new($"not everything was written: {failed}");
}

IConsumer<string, string> Reader(string group) =>
    new ConsumerBuilder<string, string>(new ConsumerConfig { BootstrapServers = address, GroupId = group, AutoOffsetReset = AutoOffsetReset.Earliest }).Build();

void Read(Range numbers, int members)
{
    var seen = new Seen(numbers, members);
    Task.WaitAll(Enumerable.Range(0, members).Select(member => Task.Factory.StartNew(() =>
    {
        using var consumer = Reader(Group);
        consumer.Subscribe(Topic);
        seen.Take(consumer, member);
        try { consumer.Commit(); }
        catch (KafkaException error) when (error.Error.Code == ErrorCode.Local_NoOffset) { } // Nothing is left to confirm.
        consumer.Close();
    }, TaskCreationOptions.LongRunning)).ToArray());
    seen.Check();
}

IEnumerable<TopicPartition> Every() => Enumerable.Range(0, Partitions).Select(p => new TopicPartition(Topic, p));

void Behind(long wanted)
{
    using var consumer = Reader(Group);
    var lag = consumer.Committed(Every(), ten).Sum(p => consumer.QueryWatermarkOffsets(p.TopicPartition, ten).High.Value - Math.Max(p.Offset.Value, 0));
    if (lag != wanted) throw new($"the group is {lag} behind");
}

Console.WriteLine($"Confluent.Kafka {typeof(TopicPartition).Assembly.GetName().Version!.ToString(3)} .NET");
using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = address }).Build();
int There() => admin.GetMetadata(ten).Topics.Find(t => t.Topic == Topic)?.Partitions.Count ?? 0;
Console.WriteLine("make a topic");
await admin.CreateTopicsAsync([new() { Name = Topic, NumPartitions = Partitions, ReplicationFactor = 1 }]);
while (There() != Partitions) Thread.Sleep(50); // Kafka shows a new topic a moment after it says that it is made.
Console.WriteLine("write");
Write(Next(First));
foreach (var kind in new[] { CompressionType.Gzip, CompressionType.Snappy, CompressionType.Lz4, CompressionType.Zstd })
{
    Console.WriteLine($"write {kind.ToString().ToLower()}");
    Write(Next(Each), kind);
}
Console.WriteLine("read in a group of two");
Read(..written, 2);
Console.WriteLine("go on where the group was");
Thread.Sleep(50);
var moment = new Timestamp(DateTime.UtcNow);
Thread.Sleep(50);
var more = Next(More);
Write(more);
Behind(More);
Read(more, 1);
Behind(0);
Console.WriteLine("read from a time on");
using (var consumer = Reader(Group + ".time"))
{
    consumer.Assign(consumer.OffsetsForTimes(Every().Select(p => new TopicPartitionTimestamp(p, moment)), ten));
    var seen = new Seen(more, 1);
    seen.Take(consumer, 0);
    seen.Check();
}
Console.WriteLine("delete the topic");
await admin.DeleteTopicsAsync([Topic]);
while (There() != 0) Thread.Sleep(50);
Console.WriteLine("passed");

// What a group has read. Each member gets the records of a key in their order, and none twice. A second member may get one again: a partition that moves to it
// begins where the group has confirmed.
class Seen(Range all, int members)
{
    readonly HashSet<int> left = [.. Enumerable.Range(all.Start.Value, all.End.Value - all.Start.Value)], there = [];
    readonly Dictionary<(int, string), int> last = [];
    DateTime end = DateTime.UtcNow.AddSeconds(40);

    public void Take(IConsumer<string, string> consumer, int member)
    {
        while (DateTime.UtcNow < end)
        {
            if (consumer.Consume(TimeSpan.FromMilliseconds(100)) is not { } came) continue;
            var (key, value, headers) = (came.Message.Key, came.Message.Value, came.Message.Headers);
            var n = int.Parse(value.Split(' ')[1]);
            if (key != $"key-{n % 97}" || value != $"value {n}" || headers.Count != 1 || headers[0].Key != "number" || Encoding.UTF8.GetString(headers[0].GetValueBytes()) != $"{n}")
                throw new($"record {n} came back as {key} {value}");
            bool alone;
            lock (left)
            {
                if (n < all.Start.Value || n >= all.End.Value || last.GetValueOrDefault((member, key), -1) >= n) throw new($"record {n} of {key} came to member {member} after {last[(member, key)]}");
                last[(member, key)] = n;
                there.Add(member);
                if (left.Remove(n) && left.Count == 0) end = DateTime.UtcNow.AddSeconds(1); // A second longer, for what should not come any more.
                alone = there.Count < members;
            }
            if (alone) Thread.Sleep(10); // Slow, so that the first one does not read everything before the others are there.
        }
    }

    public void Check()
    {
        if (left.Count > 0 || there.Count != members) throw new($"{left.Count} records are missing, and {there.Count} of {members} members have read something");
    }
}
