import java.io.*;
import java.lang.reflect.Constructor;
import java.nio.ByteBuffer;
import java.nio.file.*;
import java.util.*;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.protocol.*;
import org.apache.kafka.common.protocol.types.*;
import org.apache.kafka.common.record.internal.MemoryRecords;

/**
 * Lets Kafka's own library write every message in every version with random content. The Rust tests read each one and write it back:
 * the bytes have to be the same.
 *
 * java -cp 'kafka/libs/*' Vectors.java ../messages ../vectors.bin
 */
public class Vectors {
    static final Random random = new Random(20261225);

    static String word() {
        String letters = "abcXYZ019-_.é漢";
        StringBuilder s = new StringBuilder();
        for (int i = random.nextInt(12); i > 0; i--) s.append(letters.charAt(random.nextInt(letters.length())));
        return s.toString();
    }

    static Object value(Type t) {
        if (t.isNullable() && random.nextInt(4) == 0) return null;
        if (t instanceof Schema s) return struct(s);
        if (t.isArray()) {
            Object[] a = new Object[random.nextInt(4)];
            for (int i = 0; i < a.length; i++) a[i] = value(t.arrayElementType().get());
            return a;
        }
        if (t instanceof TaggedFields f) {
            TreeMap<Integer, Object> m = new TreeMap<>();
            f.fields().forEach((tag, field) -> { if (random.nextInt(3) > 0) m.put(tag, value(field.type)); });
            return m;
        }
        String n = t.toString();
        if (n.contains("RECORDS")) {
            byte[] b = new byte[random.nextInt(40)];
            random.nextBytes(b);
            return MemoryRecords.readableRecords(ByteBuffer.wrap(b));
        }
        if (n.contains("BYTES")) {
            byte[] b = new byte[random.nextInt(200)];
            random.nextBytes(b);
            return ByteBuffer.wrap(b);
        }
        if (n.contains("STRING")) return word();
        boolean edge = random.nextInt(5) == 0;
        return switch (n) {
            case "BOOLEAN" -> random.nextBoolean();
            case "INT8" -> (byte) random.nextInt();
            case "INT16" -> edge ? (short) -1 : (short) random.nextInt();
            case "UINT16" -> random.nextInt(65536);
            case "INT32" -> edge ? -1 : random.nextInt();
            case "UINT32" -> random.nextInt() & 0xffffffffL;
            case "INT64" -> edge ? -1L : random.nextLong();
            case "FLOAT64" -> random.nextDouble();
            case "UUID" -> edge ? Uuid.ZERO_UUID : new Uuid(random.nextLong(), random.nextLong());
            default -> throw new IllegalStateException(n);
        };
    }

    static Struct struct(Schema s) {
        Struct x = new Struct(s);
        for (BoundField f : s.fields()) x.set(f, value(f.def.type));
        return x;
    }

    public static void main(String[] args) throws Exception {
        List<String> names = new ArrayList<>();
        try (var files = Files.list(Path.of(args[0]))) {
            files.forEach(p -> names.add(p.getFileName().toString().replace(".json", "")));
        }
        Collections.sort(names);
        int count = 0;
        try (DataOutputStream out = new DataOutputStream(new BufferedOutputStream(new FileOutputStream(args[1])))) {
            for (String name : names) {
                Class<?> c = Class.forName("org.apache.kafka.common.message." + name + "Data");
                Schema[] schemas = (Schema[]) c.getField("SCHEMAS").get(null);
                Constructor<?> read = c.getConstructor(org.apache.kafka.common.protocol.Readable.class, short.class);
                // Our file can end earlier than Kafka's, where newer versions are only for its brokers.
                var valid = java.util.regex.Pattern.compile("\"validVersions\": \"(?:\\d+-)?(\\d+)\"")
                    .matcher(Files.readString(Path.of(args[0], name + ".json")));
                if (!valid.find()) throw new IllegalStateException(name);
                int last = Integer.parseInt(valid.group(1));
                for (short v = 0; v < schemas.length && v <= last; v++) {
                    if (schemas[v] == null) continue;
                    for (int round = 0; round < 6; round++) {
                        Struct x = struct(schemas[v]);
                        ByteBuffer raw = ByteBuffer.allocate(x.sizeOf());
                        x.writeTo(raw);
                        raw.flip();
                        ApiMessage m = (ApiMessage) read.newInstance(new ByteBufferAccessor(raw), v);
                        ByteBuffer b = MessageUtil.toByteBufferAccessor(m, v).buffer();
                        out.writeUTF(name);
                        out.writeShort(v);
                        out.writeInt(b.remaining());
                        out.write(b.array(), b.arrayOffset() + b.position(), b.remaining());
                        count++;
                    }
                }
            }
        }
        System.out.println(count + " messages");
    }
}
