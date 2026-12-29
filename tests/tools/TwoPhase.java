import java.io.DataInputStream;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.message.InitProducerIdRequestData;
import org.apache.kafka.common.message.InitProducerIdResponseData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.requests.AbstractResponse;
import org.apache.kafka.common.requests.InitProducerIdRequest;
import org.apache.kafka.common.requests.InitProducerIdResponse;
import org.apache.kafka.common.requests.RequestHeader;
import org.apache.kafka.common.serialization.IntegerDeserializer;
import org.apache.kafka.common.serialization.IntegerSerializer;

/**
 * Every transfer goes into a database, here a file with one line for each, and into a topic: two records in two partitions.
 * The line says which transaction belongs to it. A program that finds one open commits it if it is that of the last line.
 *
 * TwoPhase SERVER FOLDER FIRST sent|stored   Makes 40 transfers from number FIRST on, and ends without a word in the middle of the next one:
 *                                            when its records are sent, or when the database has it too.
 * TwoPhase SERVER FOLDER end                 Decides what is open, and compares the topic with the database.
 *
 * The producer of Kafka 4.4 cannot ask for two phases yet, but its classes for the request can. So the request goes to the
 * server by itself, and the producer gets the answer in the way in which Flink gives it one.
 */
public class TwoPhase {
    static final String NAME = "transfers", TOPIC = "transfers";
    static final int PARTITIONS = 3;

    static InitProducerIdResponseData begin(String server) throws Exception {
        short version = 6;
        var ask = new InitProducerIdRequest.Builder(new InitProducerIdRequestData().setTransactionalId(NAME).setTransactionTimeoutMs(60_000)
            .setEnable2Pc(true).setKeepPreparedTxn(true)).build(version);
        var header = new RequestHeader(ApiKeys.INIT_PRODUCER_ID, version, "two-phase", 1);
        var bytes = ask.serializeWithHeader(header);
        try (var s = new Socket(server.split(":")[0], Integer.parseInt(server.split(":")[1]))) {
            var all = ByteBuffer.allocate(4 + bytes.remaining()).putInt(bytes.remaining()).put(bytes);
            s.getOutputStream().write(all.array());
            var from = new DataInputStream(s.getInputStream());
            var answer = ((InitProducerIdResponse) AbstractResponse.parseResponse(ByteBuffer.wrap(from.readNBytes(from.readInt())), header)).data();
            Errors.forCode(answer.errorCode()).maybeThrow();
            return answer;
        }
    }

    static Object get(Object of, String name) throws Exception {
        var field = of.getClass().getDeclaredField(name);
        field.setAccessible(true);
        return field.get(of);
    }

    static void call(Object of, String name, Object with) throws Exception {
        for (var method : of.getClass().getDeclaredMethods()) {
            if (!method.getName().equals(name) || method.getParameterCount() != 1) continue;
            method.setAccessible(true);
            method.invoke(of, with);
            return;
        }
        throw new NoSuchMethodException(name);
    }

    static void state(Object manager, String wanted) throws Exception {
        for (var state : get(manager, "currentState").getClass().getEnumConstants())
            if (state.toString().equals(wanted)) call(manager, "transitionTo", state);
    }

    public static void main(String[] args) {
        try {
            transfer(args[0], Path.of(args[1], "database"), args);
        } catch (Exception | AssertionError e) {
            e.printStackTrace();
            System.exit(1);
        }
    }

    static void transfer(String server, Path database, String[] args) throws Exception {
        var begun = begin(server);
        var rows = Files.exists(database) ? Files.readAllLines(database) : new ArrayList<String>();
        var settings = Map.<String, Object>of("bootstrap.servers", server, "transactional.id", NAME);
        var producer = new KafkaProducer<>(settings, new IntegerSerializer(), new IntegerSerializer());
        // Only a producer that has heard of the server knows which kind of transactions it has.
        producer.partitionsFor(TOPIC);
        var manager = get(producer, "transactionManager");
        call(manager, "maybeUpdateTransactionV2Enabled", true);
        state(manager, "INITIALIZING");
        var id = get(manager, "producerIdAndEpoch").getClass().getDeclaredConstructors()[0];
        call(manager, "setProducerIdAndEpoch", id.newInstance(begun.producerId(), begun.producerEpoch()));
        state(manager, "READY");

        if (begun.ongoingTxnProducerId() >= 0) {
            producer.beginTransaction();
            var started = manager.getClass().getDeclaredField("transactionStarted");
            started.setAccessible(true);
            started.set(manager, true);
            var open = begun.ongoingTxnProducerId() + " " + begun.ongoingTxnProducerEpoch();
            boolean stored = !rows.isEmpty() && rows.get(rows.size() - 1).endsWith(" is " + open);
            if (stored) producer.commitTransaction(); else producer.abortTransaction();
            System.out.println("found " + open + " open and " + (stored ? "committed" : "aborted") + " it");
        }
        if (args[2].equals("end")) {
            producer.close();
            compare(server, rows);
            return;
        }
        int first = Integer.parseInt(args[2]);
        for (int n = first; ; n++) {
            producer.beginTransaction();
            for (int i = 0; i < 2; i++) producer.send(new ProducerRecord<>(TOPIC, (n + i) % PARTITIONS, n, i));
            producer.flush();
            boolean last = n == first + 40;
            if (last && args[3].equals("sent")) break;
            if (!last && n % 4 == 0) {
                // The database does not want this one.
                producer.abortTransaction();
                continue;
            }
            var mine = get(manager, "producerIdAndEpoch");
            Files.writeString(database, n + " is " + get(mine, "producerId") + " " + get(mine, "epoch") + "\n",
                StandardOpenOption.CREATE, StandardOpenOption.APPEND, StandardOpenOption.DSYNC);
            if (last) break;
            producer.commitTransaction();
        }
        Runtime.getRuntime().halt(9);
    }

    static void compare(String server, List<String> rows) {
        var seen = new TreeMap<Integer, Integer>();
        var settings = Map.<String, Object>of("bootstrap.servers", server, "isolation.level", "read_committed", "enable.auto.commit", false);
        try (var reader = new KafkaConsumer<>(settings, new IntegerDeserializer(), new IntegerDeserializer())) {
            var all = new ArrayList<TopicPartition>();
            for (int i = 0; i < PARTITIONS; i++) all.add(new TopicPartition(TOPIC, i));
            reader.assign(all);
            reader.seekToBeginning(all);
            var ends = reader.endOffsets(all);
            long until = System.nanoTime() + Duration.ofSeconds(30).toNanos();
            while (all.stream().anyMatch(t -> reader.position(t) < ends.get(t))) {
                if (System.nanoTime() > until) throw new AssertionError("not all of it can be read");
                for (var r : reader.poll(Duration.ofMillis(200))) seen.merge(r.key(), 1 << 4 * r.value(), Integer::sum);
            }
        }
        var wanted = new TreeMap<Integer, Integer>();
        for (var row : rows) wanted.put(Integer.valueOf(row.split(" ")[0]), 0x11);
        if (!seen.equals(wanted)) throw new AssertionError("the topic has " + seen + ", and the database " + wanted);
        System.out.println(rows.size() + " transfers");
    }
}
