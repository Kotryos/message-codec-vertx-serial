package dev.kotryos.vertxavro.benchmarks;

import dev.kotryos.vertxavro.codec.AvroMessageCodec;
import dev.kotryos.vertxavro.order.Order;
import dev.kotryos.vertxavro.order.OrderLineItem;
import dev.kotryos.vertxavro.order.proto.ProtoOrder;
import dev.kotryos.vertxavro.order.proto.ProtoOrderLineItem;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.eventbus.MessageCodec;
import io.vertx.core.eventbus.impl.codecs.JsonObjectMessageCodec;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;

import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.LongStream;

/**
 * Compares {@link AvroMessageCodec} against Vert.x's built-in {@link JsonObjectMessageCodec} (the
 * default structured codec) and a structurally identical Protobuf codec, on the three event-bus
 * operations: {@code encodeToWire} (clustered send), {@code decodeFromWire} (clustered receive)
 * and {@code transform} (local delivery). The payload is the same Order in all three encodings.
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(3)   // fresh JVMs: exposes run-to-run JIT variance that a single fork would hide
@State(Scope.Benchmark)
public class CodecBenchmark {

    private static final int LINE_ITEMS = 10;

    private final AvroMessageCodec<Order> avroCodec = new AvroMessageCodec<>(Order.class);
    private final ProtobufMessageCodec<ProtoOrder> protobufCodec =
            new ProtobufMessageCodec<>(ProtoOrder.getDefaultInstance());
    private final JsonObjectMessageCodec jsonCodec = new JsonObjectMessageCodec();

    private Order avroOrder;
    private ProtoOrder protoOrder;
    private JsonObject jsonOrder;
    private Buffer avroWire;
    private Buffer protobufWire;
    private Buffer jsonWire;

    @Setup
    public void setUp() {
        avroOrder = new Order(42L, "gift set", LongStream.range(0, LINE_ITEMS)
                .mapToObj(i -> new OrderLineItem(i, "item-" + i, (int) i + 1))
                .toList());
        protoOrder = ProtoOrder.newBuilder()
                .setId(42L)
                .setName("gift set")
                .addAllLineItems(LongStream.range(0, LINE_ITEMS)
                        .mapToObj(i -> ProtoOrderLineItem.newBuilder()
                                .setId(i).setName("item-" + i).setQuantity((int) i + 1).build())
                        .toList())
                .build();
        jsonOrder = new JsonObject()
                .put("id", 42L)
                .put("name", "gift set")
                .put("lineItems", new JsonArray(LongStream.range(0, LINE_ITEMS)
                        .mapToObj(i -> new JsonObject()
                                .put("id", i).put("name", "item-" + i).put("quantity", (int) i + 1))
                        .toList()));
        avroWire = encoded(avroCodec, avroOrder);
        protobufWire = encoded(protobufCodec, protoOrder);
        jsonWire = encoded(jsonCodec, jsonOrder);
    }

    @Benchmark
    public Buffer avroEncodeToWire() {
        return encoded(avroCodec, avroOrder);
    }

    @Benchmark
    public Buffer protobufEncodeToWire() {
        return encoded(protobufCodec, protoOrder);
    }

    @Benchmark
    public Buffer jsonObjectEncodeToWire() {
        return encoded(jsonCodec, jsonOrder);
    }

    @Benchmark
    public Order avroDecodeFromWire() {
        return avroCodec.decodeFromWire(0, avroWire);
    }

    @Benchmark
    public ProtoOrder protobufDecodeFromWire() {
        return protobufCodec.decodeFromWire(0, protobufWire);
    }

    @Benchmark
    public JsonObject jsonObjectDecodeFromWire() {
        return jsonCodec.decodeFromWire(0, jsonWire);
    }

    @Benchmark
    public Order avroTransform() {
        return avroCodec.transform(avroOrder);   // deep copy: Avro records are mutable
    }

    @Benchmark
    public ProtoOrder protobufTransform() {
        return protobufCodec.transform(protoOrder);   // no-op: Protobuf messages are immutable
    }

    @Benchmark
    public JsonObject jsonObjectTransform() {
        return jsonCodec.transform(jsonOrder);   // copy: JsonObject is mutable, like Avro records
    }

    private static <T> Buffer encoded(MessageCodec<T, T> codec, T value) {
        Buffer buffer = Buffer.buffer();
        codec.encodeToWire(buffer, value);
        return buffer;
    }
}
