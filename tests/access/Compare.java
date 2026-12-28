import java.io.PrintWriter;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.*;
import org.apache.kafka.common.acl.*;
import org.apache.kafka.common.config.*;
import org.apache.kafka.common.errors.*;
import org.apache.kafka.common.resource.*;
import org.apache.kafka.common.serialization.*;

/** What a user may do under many sets of access rules: one line for the rules, the request and how it ended. Servers that understand rules alike print the same. */
public class Compare {
    /** Rules are divided by a semicolon: allow or deny, the kind of thing, its name, an operation, and if need be a user and a host. At the end of a longer
     * name, * stands for a prefix. */
    static final String RULES = """

        allow topic orders READ
        allow topic orders WRITE
        allow topic orders CREATE
        allow topic orders DELETE
        allow topic orders ALTER
        allow topic orders DESCRIBE
        allow topic orders DESCRIBE_CONFIGS
        allow topic orders ALTER_CONFIGS
        allow topic orders ALL
        allow topic o* READ
        allow topic o* ALL
        allow topic * READ
        allow topic * WRITE
        allow topic * DESCRIBE
        allow topic * CREATE
        allow topic * CREATE; allow topic * DESCRIBE
        allow topic * DELETE
        allow topic * ALL
        allow topic * ALL; deny topic orders READ
        allow topic * ALL; deny topic orders DESCRIBE
        allow topic * ALL; deny topic orders ALL
        allow topic * ALL; deny topic o* WRITE
        allow topic * ALL; deny topic * CREATE
        allow topic new CREATE; allow topic new DESCRIBE_CONFIGS; allow topic gone DELETE; allow topic auto CREATE; allow topic auto WRITE
        allow topic orders READ User:*
        allow topic orders READ User:*; deny topic orders READ
        allow topic orders READ User:nobody
        allow topic orders READ - 127.0.0.1
        allow topic orders READ - 10.9.9.9
        allow topic orders READ; deny topic orders READ - 10.9.9.9
        allow group app READ
        allow group app DESCRIBE
        allow group app DELETE
        allow group app ALL
        allow group a* READ; allow topic * READ
        allow group app READ; allow topic orders READ
        allow group app READ; allow topic orders DESCRIBE
        allow group app READ; allow topic o* READ; deny topic wages DESCRIBE
        allow group app DESCRIBE; allow topic orders DESCRIBE
        allow group app DESCRIBE; allow topic wages DESCRIBE
        allow group app DELETE; allow topic orders READ
        allow group * ALL; allow topic * ALL
        allow cluster kafka-cluster CREATE
        allow cluster kafka-cluster DESCRIBE
        allow cluster kafka-cluster ALTER
        allow cluster kafka-cluster ALTER_CONFIGS
        allow cluster kafka-cluster DESCRIBE_CONFIGS
        allow cluster kafka-cluster IDEMPOTENT_WRITE
        allow cluster kafka-cluster CLUSTER_ACTION
        allow cluster kafka-cluster ALL
        allow cluster kafka-cluster CREATE; allow topic * DESCRIBE
        allow cluster kafka-cluster IDEMPOTENT_WRITE; allow topic orders DESCRIBE
        allow cluster kafka-cluster ALL; deny cluster kafka-cluster DESCRIBE
        allow topic * ALL; allow group * ALL; allow cluster kafka-cluster ALL
        """;
    static int workers = 16;
    static String server, mechanism, node;

    interface Act { Object run() throws Exception; }

    static Properties of(String user, Object... more) {
        var module = mechanism.equals("PLAIN") ? "plain.Plain" : "scram.Scram";
        var p = new Properties();
        p.put("bootstrap.servers", server);
        p.put("security.protocol", "SASL_PLAINTEXT");
        p.put("sasl.mechanism", mechanism);
        p.put("sasl.jaas.config", "org.apache.kafka.common.security." + module + "LoginModule required username=\"" + user + "\" password=\"" + user + "\";");
        p.put("default.api.timeout.ms", 20000);
        p.put("request.timeout.ms", 10000);
        for (int i = 0; i < more.length; i += 2) p.put((String) more[i], more[i + 1]);
        return p;
    }

    /** One user with topics and groups that begin with its name, so that others do not disturb it. */
    static class Worker {
        final String user;
        final Admin boss, own;
        final List<String> lines = new ArrayList<>();
        final TopicPartition first, second, wage;
        Uuid id;

        Worker(int n) {
            user = "u" + n;
            boss = Admin.create(of("admin"));
            own = Admin.create(of(user));
            first = new TopicPartition(name("orders"), 0);
            second = new TopicPartition(name("orders"), 1);
            wage = new TopicPartition(name("wages"), 0);
        }

        String name(String thing) { return user + "-" + thing; }

        String bare(String name) { return name.substring(user.length() + 1); }

        List<String> own(Collection<String> names) {
            return names.stream().filter(n -> n.startsWith(user + "-")).map(this::bare).sorted().toList();
        }

        void prepare() throws Exception {
            boss.createTopics(List.of(new NewTopic(name("orders"), 2, (short) 1), new NewTopic(name("wages"), 1, (short) 1))).all().get();
            // In Kafka a new topic is known a moment after the answer.
            for (int n = 0; boss.listTopics().names().get().stream().filter(t -> t.startsWith(user + "-")).count() < 2 && n < 200; n++) Thread.sleep(20);
            id = boss.describeTopics(List.of(name("orders"))).allTopicNames().get().get(name("orders")).topicId();
            write("admin", false, "orders");
            write("admin", false, "wages");
            commit("app", Map.of(first, 0L, second, 0L, wage, 0L));
            commit("other", Map.of(wage, 1L));
        }

        void commit(String group, Map<TopicPartition, Long> offsets) throws Exception {
            var all = new HashMap<TopicPartition, OffsetAndMetadata>();
            offsets.forEach((p, o) -> all.put(p, new OffsetAndMetadata(o)));
            for (int n = 0; ; n++) {
                try {
                    boss.alterConsumerGroupOffsets(name(group), all).all().get();
                    return;
                } catch (ExecutionException e) {
                    // The last member may not be gone yet.
                    if (n == 100) throw e;
                    Thread.sleep(50);
                }
            }
        }

        Object write(String who, boolean idempotent, String topic) throws Exception {
            var p = of(who, "enable.idempotence", idempotent, "max.block.ms", 4000, "delivery.timeout.ms", 10000, "linger.ms", 0, "retries", 5);
            try (var producer = new KafkaProducer<>(p, new StringSerializer(), new StringSerializer())) {
                return producer.send(new ProducerRecord<>(name(topic), 0, "k", "v")).get().partition();
            }
        }

        Object read(String protocol, String pattern) throws Exception {
            var p = of(user, "group.id", name("app"), "auto.offset.reset", "earliest", "enable.auto.commit", false, "allow.auto.create.topics", false);
            if (protocol != null) {
                commit("app", Map.of(first, 0L, second, 0L, wage, 0L));
                p.put("group.protocol", protocol);
            }
            // The client asks for the topic and for the group at the same time. If it may use neither, any of the two answers can be the first.
            try (var consumer = new KafkaConsumer<>(p, new StringDeserializer(), new StringDeserializer())) {
                if (protocol == null) consumer.assign(List.of(first));
                else if (pattern != null) consumer.subscribe(new SubscriptionPattern(name(pattern)));
                else consumer.subscribe(List.of(first.topic()));
                if (protocol == null) consumer.seekToBeginning(List.of(first));
                for (int n = 0; n < 40; n++) {
                    if (consumer.poll(Duration.ofMillis(100)).isEmpty()) continue;
                    if (protocol != null) consumer.commitSync();
                    return own(consumer.assignment().stream().map(TopicPartition::topic).distinct().toList());
                }
                return "nothing within 4 s, " + own(consumer.assignment().stream().map(TopicPartition::topic).distinct().toList());
            } catch (TopicAuthorizationException | GroupAuthorizationException e) {
                if (protocol == null) throw e;
                return "not allowed";
            }
        }

        AclBinding rule(String text) {
            var w = text.trim().split(" +");
            var kind = ResourceType.fromString(w[1]);
            var prefix = w[2].endsWith("*") && w[2].length() > 1;
            var bare = prefix ? w[2].substring(0, w[2].length() - 1) : w[2];
            var full = kind == ResourceType.CLUSTER || bare.equals("*") ? bare : name(bare);
            var who = w.length > 4 && !w[4].equals("-") ? w[4] : "User:" + user;
            var entry = new AccessControlEntry(who, w.length > 5 ? w[5] : "*", AclOperation.fromString(w[3]), AclPermissionType.fromString(w[0]));
            return new AclBinding(new ResourcePattern(kind, full, prefix ? PatternType.PREFIXED : PatternType.LITERAL), entry);
        }

        /** What the server knows by now. In Kafka a rule counts a moment after the answer. */
        void set(List<AclBinding> rules) throws Exception {
            var mine = new AccessControlEntryFilter(null, null, AclOperation.ANY, AclPermissionType.ANY);
            for (int n = 0; n < 200; n++) {
                var all = new HashSet<>(boss.describeAcls(new AclBindingFilter(ResourcePatternFilter.ANY, mine)).values().get());
                if (all.containsAll(rules)) return;
                Thread.sleep(20);
            }
            throw new IllegalStateException("the rules do not appear");
        }

        void unset(List<AclBinding> rules) throws Exception {
            if (rules.isEmpty()) return;
            boss.deleteAcls(rules.stream().map(AclBinding::toFilter).toList()).all().get();
            for (int n = 0; n < 200; n++) {
                var all = new HashSet<>(boss.describeAcls(AclBindingFilter.ANY).values().get());
                if (rules.stream().noneMatch(all::contains)) return;
                Thread.sleep(20);
            }
            throw new IllegalStateException("the rules stay");
        }

        /** Makes a topic for somebody to delete, or removes one that somebody could make. */
        void topic(String name, boolean there) throws Exception {
            try {
                if (there) boss.createTopics(List.of(new NewTopic(name(name), 1, (short) 1))).all().get();
                else boss.deleteTopics(List.of(name(name))).all().get();
            } catch (ExecutionException e) {
                if (!(e.getCause() instanceof TopicExistsException || e.getCause() instanceof UnknownTopicOrPartitionException)) throw e;
            }
            for (int n = 0; n < 100 && boss.listTopics().names().get().contains(name(name)) != there; n++) Thread.sleep(20);
        }

        Object sorted(Collection<?> all) { return all == null ? "not told" : all.stream().map(Object::toString).sorted().toList(); }

        /** Only the right to do it counts where the two servers have different settings. */
        Object allowed(Act act) throws Exception {
            try {
                act.run();
            } catch (ExecutionException e) {
                if (e.getCause() instanceof AuthorizationException) throw e;
            }
            return "allowed";
        }

        Map<String, Act> acts() {
            var all = new LinkedHashMap<String, Act>();
            var orders = List.of(name("orders"));
            var topic = new ConfigResource(ConfigResource.Type.TOPIC, name("orders"));
            var broker = new ConfigResource(ConfigResource.Type.BROKER, node);
            var hour = List.of(new AlterConfigOp(new ConfigEntry("retention.ms", "3600000"), AlterConfigOp.OpType.SET));
            var threads = List.of(new AlterConfigOp(new ConfigEntry("num.io.threads", "8"), AlterConfigOp.OpType.SET));
            all.put("list topics", () -> own(own.listTopics().names().get()));
            all.put("describe topic", () -> own.describeTopics(orders).allTopicNames().get().get(orders.get(0)).partitions().size());
            all.put("rights on topic", () -> sorted(own.describeTopics(orders, new DescribeTopicsOptions().includeAuthorizedOperations(true)).allTopicNames().get().get(orders.get(0)).authorizedOperations()));
            all.put("describe topic by id", () -> own(List.of(own.describeTopics(TopicCollection.ofTopicIds(List.of(id))).allTopicIds().get().get(id).name())));
            all.put("describe missing topic", () -> own.describeTopics(List.of(name("none"))).allTopicNames().get());
            all.put("describe missing id", () -> own.describeTopics(TopicCollection.ofTopicIds(List.of(new Uuid(7, 7)))).allTopicIds().get());
            all.put("create topic", () -> {
                topic("new", false);
                var r = own.createTopics(List.of(new NewTopic(name("new"), 1, (short) 1)));
                r.values().get(name("new")).get();
                try {
                    r.numPartitions(name("new")).get();
                } catch (ExecutionException e) {
                    return "without settings: " + cause(e);
                }
                return "with settings";
            });
            all.put("create topic that exists", () -> own.createTopics(List.of(new NewTopic(name("orders"), 1, (short) 1))).all().get());
            all.put("delete topic", () -> { topic("gone", true); return own.deleteTopics(List.of(name("gone"))).all().get(); });
            all.put("delete missing topic", () -> own.deleteTopics(List.of(name("none"))).all().get());
            all.put("delete missing id", () -> own.deleteTopics(TopicCollection.ofTopicIds(List.of(new Uuid(7, 7)))).all().get());
            all.put("more partitions", () -> own.createPartitions(Map.of(name("orders"), NewPartitions.increaseTo(3)), new CreatePartitionsOptions().validateOnly(true)).all().get());
            all.put("more partitions of a missing topic", () -> own.createPartitions(Map.of(name("none"), NewPartitions.increaseTo(3)), new CreatePartitionsOptions().validateOnly(true)).all().get());
            all.put("read settings of topic", () -> own.describeConfigs(List.of(topic)).all().get().get(topic).get("retention.ms").value());
            all.put("read settings of server", () -> own.describeConfigs(List.of(broker)).all().get().size());
            all.put("change settings of topic", () -> own.incrementalAlterConfigs(Map.of(topic, hour), new AlterConfigsOptions().validateOnly(true)).all().get());
            all.put("change settings of server", () -> allowed(() -> own.incrementalAlterConfigs(Map.of(broker, threads), new AlterConfigsOptions().validateOnly(true)).all().get()));
            all.put("first offset", () -> own.listOffsets(Map.of(first, OffsetSpec.earliest())).all().get().get(first).offset());
            all.put("first offset of a missing topic", () -> own.listOffsets(Map.of(new TopicPartition(name("none"), 0), OffsetSpec.earliest()), new ListOffsetsOptions().timeoutMs(1500)).all().get());
            all.put("delete records", () -> own.deleteRecords(Map.of(first, RecordsToDelete.beforeOffset(0))).all().get());
            all.put("write", () -> write(user, false, "orders"));
            all.put("write, idempotent", () -> write(user, true, "orders"));
            all.put("write to a missing topic", () -> { topic("auto", false); return write(user, false, "auto"); });
            all.put("read", () -> read(null, null));
            all.put("read in a classic group", () -> read("classic", null));
            all.put("read in a group", () -> read("consumer", null));
            all.put("read by pattern", () -> read("consumer", ".*"));
            all.put("commit", () -> own.alterConsumerGroupOffsets(name("app"), Map.of(first, new OffsetAndMetadata(1))).all().get());
            all.put("commit for a missing topic", () -> own.alterConsumerGroupOffsets(name("app"), Map.of(new TopicPartition(name("none"), 0), new OffsetAndMetadata(1))).all().get());
            all.put("offsets of a group", () -> { commit("app", Map.of(first, 0L, second, 0L, wage, 0L)); return sorted(own.listConsumerGroupOffsets(name("app")).partitionsToOffsetAndMetadata().get().keySet().stream().map(p -> bare(p.topic()) + p.partition()).toList()); });
            for (var p : List.of(first, wage)) {
                var asked = new ListConsumerGroupOffsetsSpec().topicPartitions(List.of(p));
                all.put("offset of a group for " + bare(p.topic()), () -> own.listConsumerGroupOffsets(Map.of(name("app"), asked)).partitionsToOffsetAndMetadata(name("app")).get().size());
            }
            all.put("list groups", () -> own(own.listGroups().all().get().stream().map(GroupListing::groupId).toList()));
            all.put("describe group", () -> own.describeConsumerGroups(List.of(name("app"))).all().get().get(name("app")).members().size());
            all.put("rights on group", () -> sorted(own.describeConsumerGroups(List.of(name("app")), new DescribeConsumerGroupsOptions().includeAuthorizedOperations(true)).all().get().get(name("app")).authorizedOperations()));
            all.put("describe missing group", () -> own.describeConsumerGroups(List.of(name("nobody"))).all().get());
            all.put("delete offsets of a group", () -> own.deleteConsumerGroupOffsets(name("app"), Set.of(first)).all().get());
            all.put("delete group", () -> { commit("app", Map.of(first, 0L)); return own.deleteConsumerGroups(List.of(name("app"))).all().get(); });
            all.put("delete missing group", () -> own.deleteConsumerGroups(List.of(name("nobody"))).all().get());
            all.put("rights on server", () -> sorted(own.describeCluster(new DescribeClusterOptions().includeAuthorizedOperations(true)).authorizedOperations().get()));
            all.put("describe quorum", () -> own.describeMetadataQuorum().quorumInfo().get().voters().size());
            all.put("list rules", () -> own.describeAcls(AclBindingFilter.ANY).values().get().size() > 0 ? "some" : "maybe none");
            var other = rule("allow topic x READ User:somebody");
            all.put("create rule", () -> { var r = own.createAcls(List.of(other)).all().get(); unset(List.of(other)); return r; });
            all.put("delete rule", () -> own.deleteAcls(List.of(other.toFilter())).all().get());
            return all;
        }

        void round(String text) throws Exception {
            var rules = Arrays.stream(text.split(";")).filter(t -> !t.isBlank()).map(this::rule).toList();
            boss.createAcls(rules).all().get();
            set(rules);
            for (var act : acts().entrySet()) {
                String said;
                try {
                    said = String.valueOf(act.getValue().run());
                } catch (Throwable e) {
                    said = cause(e);
                }
                lines.add((text.isBlank() ? "no rule" : text.trim()) + " | " + act.getKey() + " | " + said);
            }
            unset(rules);
        }
    }

    static String cause(Throwable e) {
        while (e.getCause() != null && (e instanceof ExecutionException || e instanceof CompletionException || e.getClass() == KafkaException.class)) e = e.getCause();
        return e instanceof AuthorizationException || e instanceof ApiException ? e.getClass().getSimpleName() : e.toString();
    }

    public static void main(String[] args) throws Exception {
        server = args[0];
        mechanism = args[1];
        // Where everything is open that no rule is about, a rule for one of them closes it for the others.
        if (args.length > 3 && args[3].equals("alone")) workers = 1;
        try (var boss = Admin.create(of("admin"))) {
            node = boss.describeCluster().nodes().get().iterator().next().idString();
        }
        var rules = RULES.lines().toList();
        var said = new String[rules.size()];
        var pool = Executors.newFixedThreadPool(workers);
        var parts = new ArrayList<Future<?>>();
        for (int n = 0; n < workers; n++) {
            int mine = n;
            parts.add(pool.submit(() -> {
                var w = new Worker(mine);
                w.prepare();
                for (int i = mine; i < rules.size(); i += workers) {
                    w.lines.clear();
                    w.round(rules.get(i));
                    said[i] = String.join("\n", w.lines);
                }
                return null;
            }));
        }
        for (var p : parts) p.get();
        try (var out = new PrintWriter(args[2])) {
            for (var s : said) out.println(s);
        }
        System.exit(0);
    }
}
