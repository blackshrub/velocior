import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.StateRecoveryOptions;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.core.execution.SavepointFormatType;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

public class FlinkOnce {
    static final TopicPartition out = new TopicPartition("output", 0);

    static KafkaConsumer<String, String> reader(String server, String isolation) {
        var settings = Map.<String, Object>of("bootstrap.servers", server,
            "enable.auto.commit", false, "isolation.level", isolation);
        var reader = new KafkaConsumer<>(settings, new StringDeserializer(), new StringDeserializer());
        reader.assign(List.of(out));
        reader.seek(out, 0);
        return reader;
    }

    static long end(KafkaConsumer<String, String> reader) {
        return reader.endOffsets(List.of(out)).get(out);
    }

    static void expect(KafkaConsumer<String, String> reader, int first, int last) {
        long until = System.nanoTime() + Duration.ofSeconds(45).toNanos();
        int next = first;
        while (next <= last && System.nanoTime() < until) {
            for (var r : reader.poll(Duration.ofMillis(500))) {
                if (next > last || !("line " + next).equals(r.value()))
                    throw new AssertionError("expected line " + next + ", got " + r.value());
                next++;
            }
        }
        if (next <= last) throw new AssertionError("missing line " + next);
    }

    public static void main(String[] args) {
        try {
            copy(args);
        } catch (Exception | AssertionError e) {
            e.printStackTrace();
            System.exit(1);
        }
    }

    static void copy(String[] args) throws Exception {
        String server = args[0];
        Path folder = Path.of(args[1]), saved = folder.resolve("saved");
        boolean restore = Files.exists(saved);
        var config = new Configuration();
        config.set(CheckpointingOptions.CHECKPOINTS_DIRECTORY, folder.toUri().toString());
        if (restore) config.set(StateRecoveryOptions.SAVEPOINT_PATH, Files.readString(saved));
        var env = StreamExecutionEnvironment.getExecutionEnvironment(config);
        env.setParallelism(1);
        env.enableCheckpointing(15_000);
        var source = KafkaSource.<String>builder().setBootstrapServers(server).setTopics("input")
            .setGroupId("copy").setStartingOffsets(OffsetsInitializer.earliest())
            .setValueOnlyDeserializer(new SimpleStringSchema()).build();
        var sink = KafkaSink.<String>builder().setBootstrapServers(server)
            .setDeliveryGuarantee(DeliveryGuarantee.EXACTLY_ONCE).setTransactionalIdPrefix("copy")
            .setRecordSerializer(KafkaRecordSerializationSchema.builder().setTopic(out.topic())
                .setValueSerializationSchema(new SimpleStringSchema()).build()).build();
        env.fromSource(source, WatermarkStrategy.noWatermarks(), "input").sinkTo(sink);

        try (var raw = reader(server, "read_uncommitted"); var committed = reader(server, "read_committed")) {
            // Look for a fresh copy after the old transaction, even if its records have been removed.
            if (restore) raw.seek(out, end(raw));
            var job = env.executeAsync("copy");
            if (!restore) {
                beforeKill(server, folder, job, raw, committed);
                Files.createFile(folder.resolve("ready"));
                Thread.sleep(120_000); // The runner kills this process here.
                throw new AssertionError("no kill");
            }
            expect(raw, 301, 1000);
            job.stopWithSavepoint(true, folder.toUri().toString(), SavepointFormatType.CANONICAL).get();
            job.getJobExecutionResult().get();
            expect(committed, 1, 1000);
            // A final poll may advance past a control record. No user record may follow line 1000.
            long last = end(raw);
            if (end(committed) != last || !committed.poll(Duration.ofMillis(500)).isEmpty() || committed.position(out) != last)
                throw new AssertionError("unread or uncommitted output at the end");
        }
    }

    static void beforeKill(String server, Path folder, JobClient job, KafkaConsumer<String, String> raw,
                           KafkaConsumer<String, String> committed) throws Exception {
        var settings = Map.<String, Object>of("bootstrap.servers", server);
        try (var writer = new KafkaProducer<>(settings, new StringSerializer(), new StringSerializer())) {
            for (int i = 1; i <= 300; i++) writer.send(new ProducerRecord<>("input", "line " + i));
            expect(raw, 1, 300);
            expect(committed, 1, 300);
            try (var files = Files.walk(folder.resolve(job.getJobID().toString()))) {
                var metadata = files.filter(f -> f.endsWith("_metadata")).toList();
                if (metadata.size() != 1) throw new AssertionError("expected one checkpoint, got " + metadata);
                Files.writeString(folder.resolve("saved"), metadata.get(0).getParent().toUri().toString());
            }
            long stable = end(committed);
            for (int i = 301; i <= 1000; i++) writer.send(new ProducerRecord<>("input", "line " + i));
            expect(raw, 301, 1000);
            if (!committed.poll(Duration.ofMillis(500)).isEmpty() || end(committed) != stable || end(raw) <= stable)
                throw new AssertionError("the last 700 lines are not in an open transaction");
        }
    }
}
