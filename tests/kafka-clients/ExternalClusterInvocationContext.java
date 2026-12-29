package org.apache.kafka.common.test.junit;

import kafka.server.ControllerServer;
import kafka.server.KafkaBroker;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.DescribeClusterOptions;
import org.apache.kafka.clients.admin.DescribeClusterResult;
import org.apache.kafka.clients.admin.ListTopicsOptions;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.GroupProtocol;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.network.ListenerName;
import org.apache.kafka.common.security.auth.SecurityProtocol;
import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.api.ClusterConfig;
import org.apache.kafka.common.test.api.Type;
import org.apache.kafka.common.utils.Utils;
import org.apache.kafka.server.fault.FaultHandlerException;

import org.junit.jupiter.api.extension.AfterEachCallback;
import org.junit.jupiter.api.extension.AfterTestExecutionCallback;
import org.apache.kafka.server.common.Feature;
import org.junit.jupiter.api.extension.BeforeEachCallback;
import org.junit.jupiter.api.extension.Extension;
import org.junit.jupiter.api.extension.TestTemplateInvocationContext;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assumptions.abort;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Gives the tests a server that is a program of its own, in the place of Kafka's brokers: the one whose path is in KAFKA_TEST_SERVER. Each test gets a new server
 * with an empty folder, and the harness asks it only what every client may ask. A test that wants to look inside of a broker shows as skipped.
 */
class ExternalClusterInvocationContext implements TestTemplateInvocationContext {

    /** The program. Without it the tests run against Kafka itself, as always. */
    static final String SERVER = System.getenv("KAFKA_TEST_SERVER");

    /** Kafka runs each test twice, with two ways to arrange its own servers. For any other server that is the same test again. */
    static final int VARIANTS = SERVER == null ? Type.values().length : 1;

    /** Where the servers have their data, and in logs/ what they say: a file for each test. */
    private static final Path FOLDER = Path.of(System.getenv().getOrDefault("KAFKA_TEST_FOLDER", System.getProperty("java.io.tmpdir")));

    private final String name;
    private final ClusterConfig config;

    ExternalClusterInvocationContext(String name, ClusterConfig config) {
        this.name = name;
        this.config = config;
    }

    @Override
    public String getDisplayName(int index) {
        return name + " [" + index + "]";
    }

    @Override
    public List<Extension> getAdditionalExtensions() {
        ExternalCluster cluster = new ExternalCluster(config);
        return List.of(
            (BeforeEachCallback) context -> {
                cluster.prepare(context.getRequiredTestClass().getSimpleName() + "." + context.getRequiredTestMethod().getName());
                if (config.isAutoStart()) {
                    cluster.start();
                }
            },
            (AfterTestExecutionCallback) context -> cluster.stop(),
            // The only one that is called when a test fails while it prepares itself. Otherwise its server would stay.
            (AfterEachCallback) context -> cluster.stop(),
            new ClusterInstanceParameterResolver(cluster)
        );
    }

    private static class ExternalCluster implements ClusterInstance {

        private static final String INSIDE = "This test looks inside of Kafka's own servers";

        private final ClusterConfig config;
        private final Map<String, String> properties = new TreeMap<>();
        private final AtomicBoolean started = new AtomicBoolean();
        private final AtomicBoolean stopped = new AtomicBoolean();
        private Path data;
        private Path log;
        private int port;
        private Process server;
        private String clusterId;
        private Set<Integer> brokerIds = Set.of();

        ExternalCluster(ClusterConfig config) {
            this.config = config;
        }

        void prepare(String test) throws IOException {
            log = Files.createDirectories(FOLDER.resolve("logs")).resolve(test);
            data = Files.createTempDirectory(FOLDER, "data-");
            properties.putAll(config.serverProperties());
            properties.putAll(config.perServerOverrideProperties().getOrDefault(0, Map.of()));
        }

        /** Starts the program and waits until it answers. The log begins with the properties that the program has no option for. */
        private void launch() {
            Map<String, String> unused = new TreeMap<>(properties);
            String partitions = unused.remove("num.partitions");
            String autoCreate = unused.remove("auto.create.topics.enable");
            var features = new TreeMap<>(config.features());
            if (features.getOrDefault(Feature.GROUP_VERSION, (short) 1) == 0) {
                unused.put("group.coordinator.rebalance.protocols", "classic");
                features.remove(Feature.GROUP_VERSION);
            }
            List<String> command = new ArrayList<>(List.of(SERVER, "--listen", bootstrapServers(), "--data", data.toString(),
                "--node-id", "0", "--partitions", partitions == null ? "1" : partitions,
                "--auto-create", "false".equals(autoCreate) ? "no" : "yes"));
            for (String key : List.of("group.min.session.timeout.ms", "group.max.session.timeout.ms", "group.max.size",
                    "group.consumer.max.size", "group.consumer.heartbeat.interval.ms", "group.consumer.min.heartbeat.interval.ms",
                    "group.consumer.session.timeout.ms", "group.consumer.assignment.interval.ms", "group.coordinator.rebalance.protocols",
                    "transaction.max.timeout.ms", "transactional.id.expiration.ms", "producer.id.expiration.ms")) {
                String value = unused.remove(key);
                if (value != null) {
                    command.add("--config");
                    command.add(key + "=" + value);
                }
            }
            try {
                Files.writeString(log, "Not passed on: " + unused + ", features " + features + "\n", StandardOpenOption.CREATE, StandardOpenOption.APPEND);
                server = new ProcessBuilder(command)
                    .redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.appendTo(log.toFile())).start();
                try (Admin admin = admin()) {
                    DescribeClusterResult cluster = admin.describeCluster(new DescribeClusterOptions().timeoutMs(15_000));
                    clusterId = cluster.clusterId().get();
                    brokerIds = cluster.nodes().get().stream().map(Node::id).collect(Collectors.toSet());
                }
            } catch (Exception e) {
                throw new IllegalStateException("The server does not answer, see " + log, e);
            }
        }

        /** Asks the program to end, and ends it after 10 seconds. It counts as a failure if it was gone before. */
        private void end() {
            if (server == null) {
                return;
            }
            String gone = server.isAlive() ? null : "The server ended by itself with " + server.exitValue() + ", see " + log;
            server.destroy();
            try {
                if (!server.waitFor(10, TimeUnit.SECONDS)) {
                    server.destroyForcibly().waitFor();
                }
            } catch (InterruptedException e) {
                server.destroyForcibly();
                Thread.currentThread().interrupt();
            }
            server = null;
            if (gone != null) {
                throw new AssertionError(gone);
            }
        }

        /** Asks again and again until the answer is yes, for at most 15 seconds. */
        private void waitUntil(String what, Function<Admin, KafkaFuture<Boolean>> question) throws InterruptedException {
            try (Admin admin = admin()) {
                RaftClusterInvocationContext.waitForCondition(() -> {
                    try {
                        return question.apply(admin).get();
                    } catch (InterruptedException | ExecutionException e) {
                        throw new IllegalStateException(e);
                    }
                }, what);
            }
        }

        @Override
        public void start() {
            if (!started.compareAndSet(false, true)) {
                return;
            }
            assumeTrue(config.brokerSecurityProtocol() == SecurityProtocol.PLAINTEXT, "This harness starts no server with " + config.brokerSecurityProtocol());
            try (ServerSocket free = new ServerSocket(0)) {
                port = free.getLocalPort();
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            launch();
        }

        @Override
        public void stop() {
            if (!stopped.compareAndSet(false, true)) {
                return;
            }
            try {
                end();
            } finally {
                try {
                    if (data != null) {
                        Utils.delete(data.toFile());
                    }
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            }
        }

        @Override
        public boolean started() {
            return started.get();
        }

        @Override
        public boolean stopped() {
            return stopped.get();
        }

        /** The data stays, and so does the address. */
        @Override
        public void shutdownBroker(int brokerId) {
            known(brokerId);
            end();
        }

        @Override
        public void startBroker(int brokerId) {
            known(brokerId);
            launch();
        }

        @Override
        public void restartBroker(int brokerId, Map<String, Object> changes) {
            changes.forEach((key, value) -> properties.put(key, String.valueOf(value)));
            shutdownBroker(brokerId);
            startBroker(brokerId);
        }

        private void known(int brokerId) {
            if (!brokerIds.contains(brokerId)) {
                throw new IllegalArgumentException("Unknown brokerId " + brokerId);
            }
        }

        /** With one copy, whatever the test asks for, because there is one server. */
        @Override
        public void createTopic(String topic, int partitions, short replicas, Map<String, String> configs) throws InterruptedException {
            try (Admin admin = admin()) {
                admin.createTopics(List.of(new NewTopic(topic, partitions, (short) 1).configs(configs))).all().get();
            } catch (ExecutionException e) {
                if (!(e.getCause() instanceof TopicExistsException)) {
                    throw new AssertionError("Cannot make the topic " + topic, e);
                }
            }
            waitTopicCreation(topic, partitions);
        }

        @Override
        public void createTopicWithAssignment(String topic, Map<Integer, List<Integer>> assignment) throws InterruptedException {
            createTopic(topic, assignment.size(), (short) 1, Map.of());
        }

        @Override
        public void waitTopicCreation(String topic, int partitions) throws InterruptedException {
            waitUntil(topic + " has " + partitions + " partitions", admin -> admin.describeTopics(List.of(topic)).topicNameValues().get(topic)
                .thenApply(description -> description.partitions().size() == partitions));
        }

        @Override
        public void waitTopicDeletion(String topic) throws InterruptedException {
            waitUntil(topic + " is gone", admin -> admin.listTopics(new ListTopicsOptions().listInternal(true)).names()
                .thenApply(topics -> !topics.contains(topic)));
        }

        /** One server always agrees with itself. */
        @Override
        public void ensureConsistentMetadata() {
        }

        /** Whoever starts the server has waited for it already. */
        @Override
        public void waitForReadyBrokers() {
        }

        @Override
        public Set<GroupProtocol> supportedGroupProtocols() {
            return Set.of(GroupProtocol.CLASSIC, GroupProtocol.CONSUMER);
        }

        @Override
        public String bootstrapServers() {
            return "127.0.0.1:" + port;
        }

        @Override
        public List<Integer> brokerBoundPorts() {
            return List.of(port);
        }

        @Override
        public Set<Integer> brokerIds() {
            return brokerIds;
        }

        @Override
        public String clusterId() {
            return clusterId;
        }

        @Override
        public ClusterConfig config() {
            return config;
        }

        @Override
        public Type type() {
            return Type.KRAFT;
        }

        @Override
        public ListenerName clientListener() {
            return config.brokerListenerName();
        }

        @Override
        public Map<String, Object> setClientSslConfig(Map<String, Object> configs) {
            return configs;
        }

        @Override
        public Optional<FaultHandlerException> firstFatalException() {
            return Optional.empty();
        }

        @Override
        public Optional<FaultHandlerException> firstNonFatalException() {
            return Optional.empty();
        }

        @Override
        public Map<Integer, KafkaBroker> brokers() {
            return abort(INSIDE);
        }

        @Override
        public Map<Integer, ControllerServer> controllers() {
            return abort(INSIDE);
        }

        @Override
        public Set<Integer> controllerIds() {
            return abort(INSIDE);
        }

        @Override
        public ListenerName controllerListenerName() {
            return abort(INSIDE);
        }

        @Override
        public String bootstrapControllers() {
            return abort(INSIDE);
        }

        @Override
        public void restartBrokersWithSwappedClientListenerPorts(int brokerId1, int brokerId2) {
            abort("This test needs two servers");
        }
    }
}
