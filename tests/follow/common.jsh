// Loaded before the story that run.sh is asked for: what every story needs to start velocior at NEW beside the source at OLD, to look at both and to end.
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
KafkaConsumer<byte[], byte[]> consumer(String server, String... more) {
    var p = props(server, more); p.put("enable.auto.commit", "false"); return new KafkaConsumer<>(p, new ByteArrayDeserializer(), new ByteArrayDeserializer());
}
String hex(byte[] b) { return b == null ? "null" : "'" + HexFormat.of().formatHex(b) + "'"; }
TreeMap<Long, String> records(String server, TopicPartition t, long end, String... more) {
    var out = new TreeMap<Long, String>();
    try (var c = consumer(server, more)) {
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
Process velocior;
void start(String... more) throws Exception {
    var c = new ArrayList<String>(List.of(System.getProperty("velocior"), "--listen", NEW, "--data", S + "/velocior")); c.addAll(List.of(more));
    velocior = new ProcessBuilder(c).redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.appendTo(new File(S + "/velocior.log"))).start();
    until("velocior is up", 60, () -> { if (!velocior.isAlive()) throw new IllegalStateException("velocior ended with " + velocior.exitValue()); try (var s = new Socket("127.0.0.1", 9192)) { return true; } catch (IOException e) { return false; } });
}
Thread run(Runnable r) { var t = new Thread(() -> { try { r.run(); } catch (Throwable e) { check(false, "a thread stopped: " + e); } }); t.start(); return t; }

Map<String, Long> text(Map<TopicPartition, Long> m) { var out = new TreeMap<String, Long>(); m.forEach((t, o) -> out.put(t.toString(), o)); return out; }
long begin = System.nanoTime();
/** Runs the story, and tells how it went. */
void tell(Callable<Void> story) throws Exception {
    try { story.call(); } catch (Throwable e) { check(false, "it stopped: " + e); for (var l : e.getStackTrace()) if (l.toString().contains("REPL")) System.out.println("  " + l); }
    if (velocior != null) velocior.destroyForcibly();
    if (Files.exists(Path.of(S, "velocior.log"))) for (var l : Files.readAllLines(Path.of(S, "velocior.log"))) System.out.println("log:   " + l);
    System.out.println((wrong == 0 ? "All right" : wrong + " WRONG") + ", " + (System.nanoTime() - begin) / 1_000_000_000L + " s without the start of " + SOURCE);
}
