package dev.kotryos.vertxavro.examples;

import dev.kotryos.vertxavro.codec.AvroMessageCodec;
import dev.kotryos.vertxavro.order.Order;
import dev.kotryos.vertxavro.order.OrderLineItem;
import io.reactivex.rxjava3.core.Completable;
import io.reactivex.rxjava3.subscribers.TestSubscriber;
import io.vertx.core.DeploymentOptions;
import io.vertx.core.VertxOptions;
import io.vertx.core.json.JsonObject;
import io.vertx.rxjava3.core.Vertx;
import io.vertx.rxjava3.core.eventbus.Message;
import io.vertx.rxjava3.core.eventbus.MessageConsumer;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.DatumWriter;
import org.apache.avro.io.EncoderFactory;
import org.apache.avro.specific.SpecificDatumWriter;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

import java.io.ByteArrayOutputStream;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * End-to-end over a real wire: an Avro {@link Order} produced to Kafka is picked up by
 * {@link OrderVerticle} on one Vert.x cluster node and received by the test on another, so the
 * event-bus hop runs the codec's {@code encodeToWire}/{@code decodeFromWire} for real (local
 * delivery would only call {@code transform}). Runs in the verify phase (Failsafe) because it
 * needs a Docker-provided Kafka broker.
 */
@Testcontainers
class OrderVerticleIT {

    @Container
    static final KafkaContainer KAFKA = new KafkaContainer(DockerImageName.parse("apache/kafka:3.8.1"));

    private static final String TOPIC = "orders";

    private Vertx verticleNode;
    private Vertx testNode;

    @BeforeEach
    void setUp() {
        verticleNode = Vertx.rxClusteredVertx(new VertxOptions()).blockingGet();
        testNode = Vertx.rxClusteredVertx(new VertxOptions()).blockingGet();
        // The codec must be known on both sides of the wire: the verticle's node encodes, ours decodes.
        registerOrderCodec(verticleNode);
        registerOrderCodec(testNode);
        verticleNode.rxDeployVerticle(OrderVerticle.class.getName(), options())
                .ignoreElement()
                .blockingAwait();
    }

    @AfterEach
    void tearDown() {
        Completable.mergeArray(verticleNode.rxClose(), testNode.rxClose()).blockingAwait();
    }

    @Test
    void orderFromKafkaIsDeliveredAcrossTheCluster() throws Exception {
        Order order = new Order(1L, "gift set", List.of(new OrderLineItem(100L, "cup", 1)));

        MessageConsumer<Order> consumer = testNode.eventBus().consumer(OrderVerticle.BUS_ADDRESS);
        TestSubscriber<Order> delivered = consumer.toFlowable().map(Message::body).take(1).test();
        consumer.completion().blockingAwait();   // registration has propagated across the cluster

        produce(order);

        assertTrue(delivered.await(30, TimeUnit.SECONDS), "order never arrived on the test node");
        delivered.assertComplete().assertValue(order);
    }

    private static void registerOrderCodec(Vertx vertx) {
        vertx.eventBus().getDelegate().registerDefaultCodec(Order.class, new AvroMessageCodec<>(Order.class));
    }

    private static DeploymentOptions options() {
        return new DeploymentOptions().setConfig(new JsonObject()
                .put("kafka", new JsonObject()
                        .put("bootstrap.servers", KAFKA.getBootstrapServers())
                        .put("key.deserializer", StringDeserializer.class.getName())
                        .put("value.deserializer", OrderDeserializer.class.getName())
                        .put("group.id", "orders-it")
                        .put("auto.offset.reset", "earliest"))
                .put("topic", TOPIC));
    }

    private static void produce(Order order) throws Exception {
        Properties config = new Properties();
        config.put("bootstrap.servers", KAFKA.getBootstrapServers());
        config.put("key.serializer", StringSerializer.class.getName());
        config.put("value.serializer", ByteArraySerializer.class.getName());
        try (KafkaProducer<String, byte[]> producer = new KafkaProducer<>(config)) {
            producer.send(new ProducerRecord<>(TOPIC, null, toAvroBytes(order))).get();
        }
    }

    private static byte[] toAvroBytes(Order order) throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        BinaryEncoder encoder = EncoderFactory.get().binaryEncoder(out, null);
        DatumWriter<Order> writer = new SpecificDatumWriter<>(Order.getClassSchema());
        writer.write(order, encoder);
        encoder.flush();
        return out.toByteArray();
    }
}
