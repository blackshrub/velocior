// Started by run.sh. Programs that count on transactions move from the source at OLD to velocior at NEW: some transactions are committed, some aborted, and one is left open
// by a program that is gone. Whoever moves hears which one it is and how to end it. Afterwards every deal is in the sums exactly once.
String[] COMMITTED = {"isolation.level", "read_committed"};
List<TopicPartition> ALL = List.of(new TopicPartition("deals", 0), new TopicPartition("deals", 1), new TopicPartition("sums", 0));
KafkaProducer<byte[], byte[]> producer(String server, String name, String codec) {
    var p = new KafkaProducer<>(props(server, "transactional.id", name, "compression.type", codec, "batch.size", "400", "linger.ms", "2", "transaction.timeout.ms", "600000"), new ByteArraySerializer(), new ByteArraySerializer());
    p.initTransactions(); return p;
}
byte[] bytes(long n) { return Long.toString(n).getBytes(); }
long number(byte[] b) { return Long.parseLong(new String(b)); }

// Programs that make deals. Each one is a number, and every fourth transaction is taken back. What counts is added up here.
AtomicLong counts = new AtomicLong(), added = new AtomicLong(), taken = new AtomicLong();
AtomicBoolean dealing = new AtomicBoolean(true), adding = new AtomicBoolean(true);
void deal(String server, String name, String codec, int transactions, long wait) {
    var random = new Random(name.hashCode() + transactions);
    try (var p = producer(server, name, codec)) {
        for (int i = 0; i < transactions && dealing.get(); i++) {
            p.beginTransaction(); long sum = 0;
            for (int n = 1 + random.nextInt(60); n > 0; n--) {
                long value = 1 + random.nextInt(1000); sum += value;
                p.send(new ProducerRecord<>("deals", random.nextInt(2), ("key " + random.nextInt(50)).getBytes(), bytes(value)));
                if (random.nextInt(20) == 0) p.flush(); // the batches of several programs lie between each other
            }
            if (i % 4 == 3) { p.flush(); p.abortTransaction(); taken.addAndGet(sum); } else { p.commitTransaction(); counts.addAndGet(sum); }
            if (wait > 0) sleep(wait);
        }
    }
}
// The program that adds them up: what it has read and what it has written count together or not at all. Now and then it takes a step back.
void add(String server, Predicate<Long> enough) {
    try (var p = producer(server, "adder", "none"); var c = consumer(server, "group.id", "adder", "group.protocol", "classic", "auto.offset.reset", "earliest", "max.poll.records", "37", "isolation.level", "read_committed")) {
        c.subscribe(List.of("deals")); long mine = 0; int turn = 0;
        while (!enough.test(mine)) {
            var some = c.poll(Duration.ofMillis(50)); if (some.isEmpty()) continue;
            long sum = 0; var at = new HashMap<TopicPartition, OffsetAndMetadata>();
            for (var r : some) { sum += number(r.value()); at.put(new TopicPartition(r.topic(), r.partition()), new OffsetAndMetadata(r.offset() + 1, "added")); }
            p.beginTransaction(); p.send(new ProducerRecord<>("sums", 0, null, bytes(sum))); p.sendOffsetsToTransaction(at, c.groupMetadata());
            if (++turn % 5 == 0) { p.flush(); p.abortTransaction(); at.keySet().forEach(t -> { var o = known(c, t); if (o == null) c.seekToBeginning(List.of(t)); else c.seek(t, o); }); }
            else { p.commitTransaction(); mine += sum; added.addAndGet(sum); }
        }
    }
}
OffsetAndMetadata known(KafkaConsumer<byte[], byte[]> c, TopicPartition t) { return c.committed(Set.of(t)).get(t); }
long sum(String server, String topic) throws Exception {
    long sum = 0;
    try (var a = Admin.create(props(server)); var c = consumer(server, COMMITTED)) {
        var mine = ALL.stream().filter(t -> t.topic().equals(topic)).toList(); var ends = ends(a);
        c.assign(mine); c.seekToBeginning(mine);
        while (mine.stream().anyMatch(t -> c.position(t) < ends.get(t))) for (var r : c.poll(Duration.ofMillis(50))) sum += number(r.value());
    }
    return sum;
}
Map<TopicPartition, Long> ends(Admin a) throws Exception {
    var out = new HashMap<TopicPartition, Long>(); a.listOffsets(ALL.stream().collect(Collectors.toMap(t -> t, t -> OffsetSpec.latest()))).all().get().forEach((t, i) -> out.put(t, i.offset())); return out;
}
String said() throws Exception { return Files.readString(Path.of(S, "velocior.log")); }
int stop() throws Exception { velocior.destroy(); return velocior.waitFor(); }

void all() throws Exception {
    var there = Admin.create(props(OLD));
    there.createTopics(List.of(new NewTopic("deals", 2, (short) 1), new NewTopic("sums", 1, (short) 1))).all().get();
    // 1. The programs work at the source, three at the same time, and go on while velocior copies.
    var first = List.of(run(() -> deal(OLD, "shop", "none", 60, 0)), run(() -> deal(OLD, "phone", "zstd", 60, 0)), run(() -> deal(OLD, "agent", "lz4", 60, 0))); for (var t : first) t.join();
    long seeded = counts.get();
    var adder = run(() -> add(OLD, mine -> !adding.get()));
    var writers = List.of(run(() -> deal(OLD, "shop", "none", 1 << 30, 20)), run(() -> deal(OLD, "phone", "gzip", 1 << 30, 20)));
    start("--follow", OLD); until("the copy has caught up", 60, () -> said().contains("caught up")); until("a sum is there", 60, () -> added.get() > 0); sleep(2_000);
    // 2. A program is killed in the middle of a transaction, and the others go on for a while.
    var gone = producer(OLD, "gone", "none"); gone.beginTransaction(); gone.send(new ProducerRecord<>("deals", 0, null, bytes(1_000_000))).get();
    // Another one has only stored the first position of a group. No record is missing for it, and a list of the positions does not show it.
    long sixth = records(OLD, ALL.get(1), 100, COMMITTED).keySet().stream().skip(5).findFirst().get(); // a position where Redpanda shows nothing would move to the next record
    var starts = Map.of(ALL.get(1), new OffsetAndMetadata(sixth, "first")); var newcomer = producer(OLD, "newcomer", "none"); newcomer.beginTransaction();
    try (var c = consumer(OLD, "group.id", "newcomer")) { newcomer.sendOffsetsToTransaction(starts, c.groupMetadata()); } sleep(1_000);
    long open; try (var c = consumer(OLD, COMMITTED)) { open = c.endOffsets(ALL).get(ALL.get(0)); } // Redpanda begins one with an offset of its own
    dealing.set(false); for (var t : writers) t.join(); adding.set(false); adder.join(); long live = counts.get() - seeded;
    int code = stop(); String log = said(); boolean tool = !SOURCE.equals("Redpanda"); String end = tool ? "abort --topic deals --partition 0 --start-offset " + open : "once its timeout is over";
    check(code == 1 && log.contains("records missing here: ") && log.contains("partition 0 waits at offset " + open + " for") && log.contains("(transactional.id gone)") && log.contains(end), "an open transaction holds up the switch: velocior ended with " + code + ", names the transaction and says how it ends");
    // 3. The very command from the message.
    List<String> heard = List.of("no command");
    if (tool) {
        var line = log.lines().filter(l -> l.contains(end)).findFirst().orElseThrow(() -> new IllegalStateException("no command in: " + log)); var words = line.substring(line.indexOf("kafka-transactions.sh")).split(" ");
        heard = tool(words[0], Arrays.copyOfRange(words, 1, words.length));
    } else { System.out.println("NOTE   " + SOURCE + " lacks the request that ends a transaction from outside (WriteTxnMarkers), so its program does it"); gone.abortTransaction(); }
    long until = System.nanoTime() + 10_000_000_000L; boolean ended = false;
    while (!ended && System.nanoTime() < until) try (var c = consumer(OLD, COMMITTED)) { c.assign(ALL); ended = c.endOffsets(ALL).equals(ends(there)); }
    check(ended, (tool ? "the command from the message ends it" : "it is ended") + (ended ? "" : ": " + heard));
    start("--follow", OLD); code = stop(); String half = said().substring(log.length());
    check(code == 1 && half.contains("all records are here") && half.contains("moves group newcomer in topic deals partition 1"), "the first position of a group in an open transaction holds up the switch too: velocior ended with " + code);
    newcomer.commitTransaction();
    start("--follow", OLD); code = stop(); String again = said().substring(log.length() + half.length());
    check(code == 0 && again.contains("all records are here"), "started again, velocior ended with " + code + (code == 0 ? " and said that all records are here" : ""));
    // 4. Both have the same.
    var oldEnds = ends(there); start(); var here = Admin.create(props(NEW)); var newEnds = ends(here); int same = 0, all = 0; String other = "";
    for (var t : ALL) {
        var a = records(OLD, t, oldEnds.get(t), COMMITTED); var b = records(NEW, t, newEnds.get(t), COMMITTED); all += a.size();
        for (var r : a.entrySet()) if (r.getValue().equals(b.get(r.getKey()))) same++;
        if (!a.equals(b)) other += ", " + t + " has " + b.size() + " instead of " + a.size();
    }
    check(same == all && other.isEmpty() && newEnds.equals(oldEnds), same + " of " + all + " committed records are the same, ends " + new TreeMap<>(text(oldEnds)) + (newEnds.equals(oldEnds) ? "" : " / " + new TreeMap<>(text(newEnds))) + other);
    var x = there.listConsumerGroupOffsets("adder").partitionsToOffsetAndMetadata().get(); var y = here.listConsumerGroupOffsets("adder").partitionsToOffsetAndMetadata().get(); boolean equal = x.size() == 2 && x.keySet().equals(y.keySet());
    for (var t : x.keySet()) equal &= y.containsKey(t) && x.get(t).offset() == y.get(t).offset() && x.get(t).metadata().equals(y.get(t).metadata());
    var z = here.listConsumerGroupOffsets("newcomer").partitionsToOffsetAndMetadata().get(); equal &= z.equals(starts);
    check(equal, "the positions that were stored in transactions are the same" + (equal ? "" : ": " + x + " / " + y + " and " + z));
    // 5. The same programs go on at velocior, with the same names.
    long before = sum(NEW, "sums"), moved = counts.get(); dealing.set(true);
    var after = List.of(run(() -> deal(NEW, "shop", "none", 30, 0)), run(() -> deal(NEW, "phone", "zstd", 30, 0)), run(() -> deal(NEW, "gone", "snappy", 30, 0))); for (var t : after) t.join();
    long rest = counts.get() - before; add(NEW, mine -> mine >= rest);
    long deals = sum(NEW, "deals"), sums = sum(NEW, "sums");
    check(live > 0 && before > 0 && before < moved && taken.get() > 0, "deals that count: " + seeded + " before the copy, " + live + " during it, " + (counts.get() - moved) + " at velocior. Taken back: " + taken + ". Added up at " + SOURCE + ": " + before);
    check(deals == counts.get() && sums == deals, "every deal counts once: " + counts + " made, " + deals + " in the topic, " + sums + " added up");
}
tell(() -> { all(); return null; });
/exit wrong
