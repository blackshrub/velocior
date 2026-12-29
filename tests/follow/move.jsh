// Started by run.sh. Kafka runs at OLD, or the SOURCE that stands in its place. This fills it, starts velocior at NEW with --follow, makes the switch and compares.
import java.time.Duration;
import java.util.concurrent.atomic.*;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.requests.AbstractResponse;
import org.apache.kafka.common.requests.FetchRequest;
import org.apache.kafka.common.requests.FetchResponse;
import org.apache.kafka.common.requests.RequestHeader;
import org.apache.kafka.common.serialization.*;

String OLD = "127.0.0.1:9092", NEW = "127.0.0.1:9192", S = System.getProperty("folder"), SOURCE = System.getProperty("source");
Map<String, Integer> TOPICS = new TreeMap<>(Map.of("plain", 3, "packed", 2, "cut", 1));
Map<String, List<String>> GROUPS = new TreeMap<>(Map.of("one", List.of("plain", "packed", "cut"), "two", List.of("packed", "cut")));
Map<String, String> PROTOCOL = new TreeMap<>(Map.of("one", "classic", "two", "consumer")); // at the source. velocior has only the classic one
long CUT = 2010, START = System.currentTimeMillis() - 3 * 86_400_000L;
int wrong = 0;
void check(boolean ok, String what) { if (!ok) wrong++; System.out.println((ok ? "OK     " : "WRONG  ") + what); }
void sleep(long ms) { try { Thread.sleep(ms); } catch (InterruptedException e) { throw new RuntimeException(e); } }
void until(String what, int seconds, Callable<Boolean> done) throws Exception {
    for (long end = System.nanoTime() + seconds * 1_000_000_000L; !done.call(); sleep(1)) if (System.nanoTime() > end) throw new IllegalStateException(what + ": not within " + seconds + " s");
}
long ms(long from, long to) { return (to - from + 500_000) / 1_000_000; }
Properties props(String server, String... more) {
    var p = new Properties(); p.put("bootstrap.servers", server);
    for (int i = 0; i < more.length; i += 2) p.put(more[i], more[i + 1]);
    return p;
}
List<TopicPartition> parts(Collection<String> topics) {
    var l = new ArrayList<TopicPartition>();
    for (var t : new TreeSet<>(topics)) for (int i = 0; i < TOPICS.get(t); i++) l.add(new TopicPartition(t, i));
    return l;
}

// Writing: every record has its own timestamp (not in order), some have no key, no value, an empty value, headers twice or without a value.
AtomicLong made = new AtomicLong(), lastAck = new AtomicLong();
AtomicInteger refused = new AtomicInteger();
AtomicBoolean writing = new AtomicBoolean(true), reading = new AtomicBoolean(true);
Callback heard = (where, e) -> { if (e == null) lastAck.set(System.nanoTime()); else { refused.incrementAndGet(); System.out.println("refused: " + e); } };
ProducerRecord<byte[], byte[]> make(String topic, int partition) {
    long n = made.getAndIncrement(); var r = new Random(n); var headers = new RecordHeaders();
    for (int i = 0; i < n % 4; i++) headers.add("h" + r.nextInt(2), n % 5 == 0 ? null : ("header " + n).getBytes());
    byte[] value = n % 11 == 0 ? null : n % 13 == 0 ? new byte[0] : ("record " + n + " ").repeat(1 + r.nextInt(30)).getBytes();
    return new ProducerRecord<>(topic, partition, START + n * 37 - r.nextInt(5000), n % 7 == 0 ? null : ("key " + r.nextInt(500)).getBytes(), value, headers);
}
KafkaProducer<byte[], byte[]> producer(String server, String codec) {
    return new KafkaProducer<>(props(server, "compression.type", codec, "linger.ms", "5", "batch.size", "8192", "delivery.timeout.ms", "60000", "request.timeout.ms", "10000"), new ByteArraySerializer(), new ByteArraySerializer());
}
/** Writes `count` records, or until the switch, each producer 60 per partition in turn, so that every partition has batches of every codec. */
void write(String topic, int count, long wait, String... codecs) {
    var out = new ArrayList<KafkaProducer<byte[], byte[]>>(); for (var c : codecs) out.add(producer(OLD, c));
    int turn = 60 * TOPICS.get(topic);
    for (int i = 0; i < count && writing.get(); i++) {
        var p = out.get(i / turn % out.size()); p.send(make(topic, i % TOPICS.get(topic)), heard);
        if (i % turn == turn - 1) p.flush();
        if (wait > 0) sleep(wait);
    }
    for (var p : out) p.close();
}

// Reading as a member of a group: after every poll a commit with a note.
Map<String, Map<TopicPartition, List<Long>>> read = new ConcurrentHashMap<>();
int count(String group) { return read.get(group).values().stream().mapToInt(List::size).sum(); }
KafkaConsumer<byte[], byte[]> consumer(String server, String... more) {
    var p = props(server, more); p.put("enable.auto.commit", "false"); return new KafkaConsumer<>(p, new ByteArrayDeserializer(), new ByteArrayDeserializer());
}
void read(String server, String group, String reset, String most, long wait, Predicate<Map<TopicPartition, Long>> enough) {
    var mine = read.computeIfAbsent(group, g -> new ConcurrentHashMap<>());
    try (var c = consumer(server, "group.id", group, "group.protocol", server.equals(OLD) ? PROTOCOL.get(group) : "classic", "auto.offset.reset", reset, "max.poll.records", most, "max.partition.fetch.bytes", "16384")) {
        c.subscribe(GROUPS.get(group));
        var at = new HashMap<TopicPartition, Long>(); var epoch = new HashMap<TopicPartition, Optional<Integer>>(); long end = System.nanoTime() + 30_000_000_000L;
        while (!enough.test(at)) {
            if (System.nanoTime() > end) throw new IllegalStateException("group " + group + " at " + server + " did not get there in 30 s, it is at " + at);
            for (var r : c.poll(Duration.ofMillis(50))) {
                var t = new TopicPartition(r.topic(), r.partition()); epoch.put(t, r.leaderEpoch());
                mine.computeIfAbsent(t, x -> new ArrayList<>()).add(r.offset());
            }
            var notes = new HashMap<TopicPartition, OffsetAndMetadata>();
            for (var t : c.assignment()) { at.put(t, c.position(t)); notes.put(t, new OffsetAndMetadata(at.get(t), epoch.getOrDefault(t, Optional.empty()), "group " + group + " was in " + t + " up to " + at.get(t) + " \u2713")); }
            if (!notes.isEmpty()) c.commitSync(notes);
            if (wait > 0) sleep(wait);
        }
    }
}
void read(String server, String group, String reset, Predicate<Map<TopicPartition, Long>> enough) { read(server, group, reset, "97", 0, enough); }

// Looking at a server.
Map<TopicPartition, Long> offsets(Admin a, OffsetSpec which) throws Exception {
    var ask = new HashMap<TopicPartition, OffsetSpec>(); for (var t : parts(TOPICS.keySet())) ask.put(t, which);
    var out = new HashMap<TopicPartition, Long>(); a.listOffsets(ask).all().get().forEach((t, i) -> out.put(t, i.offset())); return out;
}
String hex(byte[] b) { return b == null ? "null" : "'" + HexFormat.of().formatHex(b) + "'"; }
TreeMap<Long, String> records(String server, TopicPartition t, long end) {
    var out = new TreeMap<Long, String>();
    try (var c = consumer(server)) {
        c.assign(List.of(t)); c.seekToBeginning(List.of(t));
        while (c.position(t) < end) for (var r : c.poll(Duration.ofMillis(50))) {
            var h = new StringBuilder(); r.headers().forEach(x -> h.append(' ').append(x.key()).append('=').append(hex(x.value())));
            out.put(r.offset(), r.timestampType() + " " + r.timestamp() + " key " + hex(r.key()) + " value " + hex(r.value()) + " headers" + h);
        }
    }
    return out;
}
List<String> tool(String name, String... args) {
    try {
        var c = new ArrayList<String>(List.of(System.getProperty("kafka") + "/bin/" + name)); c.addAll(List.of(args));
        var p = new ProcessBuilder(c).redirectErrorStream(true).start(); var out = new String(p.getInputStream().readAllBytes()); p.waitFor(); return out.lines().toList();
    } catch (Exception e) { throw new RuntimeException(e); }
}
/** The batches as the source sends them, in the words of kafka-dump-log. */
List<String> sent(Map<TopicPartition, Long> starts, Map<TopicPartition, Long> ends) throws Exception {
    var out = new ArrayList<String>(); short version = 11; var header = new RequestHeader(ApiKeys.FETCH, version, "batches", 1);
    try (var s = new Socket("127.0.0.1", 9092)) {
        var to = new DataOutputStream(s.getOutputStream()); var from = new DataInputStream(s.getInputStream());
        for (var t : starts.keySet()) {
            out.add("Dumping /" + t);
            for (long at = starts.get(t), next; at < ends.get(t); at = next) {
                var ask = FetchRequest.Builder.forConsumer(version, 1000, 1, Map.of(t, new FetchRequest.PartitionData(Uuid.ZERO_UUID, at, -1, 1 << 20, Optional.empty()))).build(version).serializeWithHeader(header);
                to.writeInt(ask.remaining()); to.write(ask.array(), ask.position(), ask.remaining()); to.flush(); next = at;
                var part = ((FetchResponse) AbstractResponse.parseResponse(java.nio.ByteBuffer.wrap(from.readNBytes(from.readInt())), header)).data().responses().get(0).partitions().get(0);
                for (var b : FetchResponse.recordsOrFail(part).batches()) { out.add("baseOffset: " + b.baseOffset() + " lastOffset: " + b.lastOffset() + " compresscodec: " + b.compressionType().name); next = b.nextOffset(); }
                if (next == at) throw new IllegalStateException(SOURCE + " sends no batch of " + t + " at " + at + ", error " + part.errorCode());
            }
        }
    }
    return out;
}
TreeSet<String> described(String server) {
    var out = new TreeSet<String>();
    for (var l : tool("kafka-consumer-groups.sh", "--bootstrap-server", server, "--describe", "--all-groups")) {
        var w = l.trim().split("\\s+"); if (w.length > 5 && GROUPS.containsKey(w[0])) out.add(w[0] + " " + w[1] + "-" + w[2] + " at " + w[3]); else if (!l.isBlank() && !w[0].equals("GROUP") && !l.contains("no active members")) System.out.println("tool at " + server + ": " + l);
    }
    return out;
}
Process velocior;
void start(String... more) throws Exception {
    var c = new ArrayList<String>(List.of(System.getProperty("velocior"), "--listen", NEW, "--data", S + "/velocior")); c.addAll(List.of(more));
    velocior = new ProcessBuilder(c).redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.appendTo(new File(S + "/velocior.log"))).start();
    until("velocior is up", 60, () -> { if (!velocior.isAlive()) throw new IllegalStateException("velocior ended with " + velocior.exitValue()); try (var s = new Socket("127.0.0.1", 9192)) { return true; } catch (IOException e) { return false; } });
}
Thread run(Runnable r) { var t = new Thread(() -> { try { r.run(); } catch (Throwable e) { check(false, "a thread stopped: " + e); } }); t.start(); return t; }

void all() throws Exception {
    // 1. The source.
    var there = Admin.create(props(OLD)); var all = parts(TOPICS.keySet());
    if (tool("kafka-broker-api-versions.sh", "--bootstrap-server", OLD).stream().noneMatch(l -> l.contains("ConsumerGroupHeartbeat(68)") && !l.contains("UNSUPPORTED"))) {
        PROTOCOL.put("two", "classic"); System.out.println("NOTE   " + SOURCE + " lacks the consumer protocol for groups (ConsumerGroupHeartbeat), so the group two is a classic one there");
    }
    // A group can have its own settings before the first member joins or commits an offset.
    var idle = new ConfigResource(ConfigResource.Type.GROUP, "idle");
    var option = new ConfigEntry("consumer.session.timeout.ms", "51000");
    if (SOURCE.equals("Kafka")) {
        var changes = List.of(new AlterConfigOp(option, AlterConfigOp.OpType.SET));
        there.incrementalAlterConfigs(Map.of(idle, changes)).all().get();
    }
    there.createTopics(TOPICS.entrySet().stream().map(t -> new NewTopic(t.getKey(), t.getValue(), (short) 1)).toList()).all().get();
    write("plain", 5000, 0, "none"); write("packed", 4500, 0, "zstd", "lz4", "gzip", "snappy"); write("cut", 4000, 0, "none");
    for (int i = 0; i < 8; i++) for (var t : TOPICS.keySet()) write(t, TOPICS.get(t), 0, "none"); // programs that wrote one record per partition and ended
    Files.writeString(Path.of(S, "cut.json"), "{\"version\":1,\"partitions\":[{\"topic\":\"cut\",\"partition\":0,\"offset\":" + CUT + "}]}");
    var deleted = tool("kafka-delete-records.sh", "--bootstrap-server", OLD, "--offset-json-file", S + "/cut.json");
    read(OLD, "one", "earliest", at -> at.size() == 6 && count("one") >= 3000);
    read(OLD, "two", "earliest", at -> at.size() == 3 && count("two") >= 1500);
    int before = count("one"); long seeded = made.get();
    // 2. The copy, while programs write and the group "one" reads on at Kafka.
    var writers = List.of(run(() -> write("plain", 1 << 30, 5, "none")), run(() -> write("packed", 1 << 30, 5, "zstd", "lz4", "gzip", "snappy")), run(() -> write("cut", 1 << 30, 5, "none")));
    var reader = run(() -> read(OLD, "one", "none", "20", 50, at -> !reading.get())); // slower than the programs write: it stops in the middle
    start("--follow", OLD); var here = Admin.create(props(NEW)); sleep(10_000);
    // A program that already writes to velocior: its record has to wait for the switch.
    var early = producer(NEW, "none"); var waits = early.send(make("plain", 1)); sleep(2_000);
    // 3. The switch.
    writing.set(false); for (var t : writers) t.join();
    long last = lastAck.get(); int live = (int) (made.get() - seeded - 1); reading.set(false); reader.join(); long quiet = System.nanoTime(); int atKafka = count("one");
    // Nobody asks here whether the copy is complete: velocior waits for the last records, and says so when it ends.
    boolean waited = !waits.isDone(); velocior.destroy(); int code = velocior.waitFor(); long gone = System.nanoTime();
    var ends = offsets(there, OffsetSpec.latest()); boolean said = Files.readString(Path.of(S, "velocior.log")).contains("all records are here");
    start(); long up = System.nanoTime();
    var since = new HashMap<TopicPartition, Long>(); var first = producer(NEW, "none"); first.send(make("plain", 0)).get(); long accepted = System.nanoTime();
    waits.get(30, TimeUnit.SECONDS); long through = System.nanoTime(); early.close(); first.close();
    since.merge(all.get(3), 0L, Long::sum); since.merge(new TopicPartition("plain", 0), 1L, Long::sum); since.merge(new TopicPartition("plain", 1), 1L, Long::sum);
    for (int i = 0; i < 12; i++) try (var p = producer(NEW, "none")) { for (var t : all) { p.send(make(t.topic(), t.partition()), heard); since.merge(t, 1L, Long::sum); } } // new programs, one record per partition each
    if (SOURCE.equals("Kafka")) {
        var copied = here.describeConfigs(List.of(idle)).all().get().get(idle).get(option.name());
        check(copied != null && option.value().equals(copied.value()) && copied.source() == ConfigEntry.ConfigSource.DYNAMIC_GROUP_CONFIG,
            "a group without a position kept its setting through the switch");
    }
    // What was there.
    boolean own = SOURCE.equals("Redpanda"); if (own) System.out.println("NOTE   " + SOURCE + " lacks files that kafka-dump-log can read, so its batches are looked at as it sends them");
    var dump = own ? sent(offsets(there, OffsetSpec.earliest()), ends) : tool("kafka-dump-log.sh", "--files", all.stream().map(t -> S + "/kafka/" + t + "/00000000000000000000.log").collect(Collectors.joining(",")));
    var codecs = new TreeMap<String, Integer>(); String file = ""; boolean inside = false;
    for (var l : dump) {
        if (l.startsWith("Dumping")) file = l;
        if (!l.startsWith("baseOffset:")) continue;
        var w = l.split("\\s+"); if (file.contains("/packed-")) codecs.merge(w[Arrays.asList(w).indexOf("compresscodec:") + 1], 1, Integer::sum);
        if (file.contains("/cut-") && Long.parseLong(w[1]) < CUT && CUT <= Long.parseLong(w[3])) inside = true;
    }
    var starts = offsets(there, OffsetSpec.earliest());
    check(codecs.keySet().containsAll(List.of("zstd", "lz4", "gzip")) && starts.get(new TopicPartition("cut", 0)) == CUT && inside, "source: batches of packed " + codecs + ", cut begins at " + starts.get(new TopicPartition("cut", 0)) + (inside ? ", inside a batch" : ", NOT inside a batch"));
    check(live > 3000 && atKafka - before > 1000 && atKafka < made.get() - CUT - 1000, "while it copied, programs wrote " + live + " records at " + SOURCE + " and the group one read " + (atKafka - before) + ", it stopped in the middle");
    check(code == 0 && said, "velocior ended with " + code + " after SIGTERM" + (said ? " and said that all records are here" : ""));
    check(waited, "a record sent to velocior before the switch had to wait, it was accepted " + ms(last, through) + " ms after the last one at " + SOURCE);
    // 3. Everything is the same.
    int same = 0, sum = 0, added = 0; String other = ""; var newEnds = offsets(here, OffsetSpec.latest()); var newStarts = offsets(here, OffsetSpec.earliest()); var exist = new HashMap<TopicPartition, Set<Long>>();
    for (var t : all) {
        var a = records(OLD, t, ends.get(t)); var b = records(NEW, t, newEnds.get(t)); sum += a.size(); added += b.tailMap(ends.get(t)).size();
        for (var r : a.entrySet()) if (r.getValue().equals(b.get(r.getKey()))) same++; else if (other.isEmpty()) other = ", first other one " + t + " " + r.getKey() + ": " + r.getValue() + " / " + b.get(r.getKey());
        if (b.headMap(ends.get(t)).size() != a.size()) other += ", " + t + " has " + b.headMap(ends.get(t)).size() + " records instead of " + a.size();
        exist.put(t, b.keySet()); a.keySet().forEach(o -> { if (!b.containsKey(o)) exist.get(t).add(o); });
    }
    check(same == sum && other.isEmpty(), same + " of " + sum + " records are the same in offset, timestamp, key, value and headers" + other);
    check(newStarts.equals(starts), "begin of the partitions: " + SOURCE + " " + new TreeMap<>(text(starts)) + ", velocior " + new TreeMap<>(text(newStarts)));
    var minus = new HashMap<TopicPartition, Long>(); newEnds.forEach((t, e) -> minus.put(t, e - since.get(t)));
    check(minus.equals(ends), "end of the partitions: " + SOURCE + " " + new TreeMap<>(text(ends)) + ", velocior " + new TreeMap<>(text(minus)) + " and what was written there since");
    long want = since.values().stream().mapToLong(x -> x).sum(); check(added == want && refused.get() == 0, added + " of " + want + " records written to velocior after the switch are there, by 14 new programs");
    int positions = 0, equal = 0; String off = "";
    for (var g : GROUPS.keySet()) {
        var a = there.listConsumerGroupOffsets(g).partitionsToOffsetAndMetadata().get(); var b = here.listConsumerGroupOffsets(g).partitionsToOffsetAndMetadata().get(); positions += Math.max(a.size(), b.size());
        for (var t : a.keySet()) { var x = a.get(t); var y = b.get(t); if (y != null && x.offset() == y.offset() && x.metadata().equals(y.metadata())) equal++; else off += ", " + g + " " + t + ": " + x + " / " + y; }
    }
    check(positions == 9 && equal == positions, equal + " of " + positions + " positions of the two groups are the same, with their notes" + off);
    var one = CompletableFuture.supplyAsync(() -> described(OLD)); var two = described(NEW);
    check(two.size() == 9 && one.get().equals(two), "kafka-consumer-groups --describe says the same at both, " + two.size() + " lines" + (one.get().equals(two) ? "" : ": " + one.get() + " / " + two));
    // Both groups read on at velocior.
    var on = GROUPS.keySet().stream().map(g -> run(() -> read(NEW, g, "none", at -> at.size() == parts(GROUPS.get(g)).size() && at.entrySet().stream().allMatch(e -> e.getValue().equals(newEnds.get(e.getKey())))))).toList();
    var kafka = Map.of("one", atKafka, "two", count("two")); for (var t : on) t.join();
    for (var g : GROUPS.keySet()) {
        int twice = 0, missing = 0, strange = 0, should = 0;
        for (var t : parts(GROUPS.get(g))) {
            var got = read.get(g).getOrDefault(t, List.of()); var set = new HashSet<>(got); should += exist.get(t).size(); twice += got.size() - set.size();
            for (var o : exist.get(t)) if (!set.contains(o)) missing++;
            for (var o : set) if (!exist.get(t).contains(o)) strange++;
        }
        check(twice == 0 && missing == 0 && strange == 0, "group " + g + " (" + PROTOCOL.get(g) + " at " + SOURCE + "): " + should + " records, " + kafka.get(g) + " read at " + SOURCE + ", " + (count(g) - kafka.get(g)) + " at velocior, repeated " + twice + ", missing " + missing + (strange > 0 ? ", unknown " + strange : ""));
    }
    // 4. The pause.
    check(true, "producers stood still for " + ms(last, accepted) + " ms: the group stops " + ms(last, quiet) + ", velocior brings the rest and ends " + ms(quiet, gone) + ", starts " + ms(gone, up) + ", takes the first record " + ms(up, accepted));
}
Map<String, Long> text(Map<TopicPartition, Long> m) { var out = new TreeMap<String, Long>(); m.forEach((t, o) -> out.put(t.toString(), o)); return out; }
long begin = System.nanoTime();
try { all(); } catch (Throwable e) { check(false, "it stopped: " + e); for (var l : e.getStackTrace()) if (l.toString().contains("REPL")) System.out.println("  " + l); }
if (velocior != null) velocior.destroyForcibly();
if (Files.exists(Path.of(S, "velocior.log"))) for (var l : Files.readAllLines(Path.of(S, "velocior.log"))) System.out.println("log:   " + l);
System.out.println((wrong == 0 ? "All right" : wrong + " WRONG") + ", " + (System.nanoTime() - begin) / 1_000_000_000L + " s without the start of " + SOURCE);
/exit wrong
