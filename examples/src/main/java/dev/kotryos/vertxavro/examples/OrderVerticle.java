package dev.kotryos.vertxavro.examples;

import dev.kotryos.vertxavro.order.Order;
import io.reactivex.rxjava3.core.Completable;
import io.reactivex.rxjava3.core.Maybe;
import io.vertx.core.json.JsonObject;
import io.vertx.rxjava3.core.AbstractVerticle;
import io.vertx.rxjava3.kafka.client.consumer.KafkaConsumer;
import io.vertx.rxjava3.kafka.client.consumer.KafkaConsumerRecord;

import java.lang.System.Logger;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * Consumes Avro {@link Order}s from a Kafka topic and hands each one to the rest of the system over
 * the Vert.x event bus — where {@code AvroMessageCodec} carries the very same generated type. One
 * schema, both transports.
 *
 * <p>The Kafka client properties and the topic come entirely from the deployment {@code config()}
 * (the {@code "kafka"} object and {@code "topic"} key). The {@link Order} event-bus codec is
 * registered once by whoever deploys this verticle.
 */
public final class OrderVerticle extends AbstractVerticle {

    public static final String BUS_ADDRESS = "orders.processed";

    private static final Logger LOG = System.getLogger(OrderVerticle.class.getName());

    private KafkaConsumer<String, Order> consumer;

    @Override
    public Completable rxStart() {
        return Completable.defer(() -> {
            consumer = KafkaConsumer.create(vertx, kafkaConfig(config()));
            // Processing: RxJava subscribe — activates the infinite record stream.
            // Runs until rxStop closes the consumer, so it must not be what deployment waits on.
            consumer.toFlowable()
                    .map(KafkaConsumerRecord::value)
                    .subscribe(order -> vertx.eventBus().send(BUS_ADDRESS, order),
                            failure -> LOG.log(Logger.Level.ERROR, "order stream failed", failure));
            // Readiness: Kafka subscribe — joins the consumer group.
            // Finite, so deployment completes once the topic subscription is accepted.
            return consumer.subscribe(config().getString("topic"));
        });
    }

    @Override
    public Completable rxStop() {
        return Maybe.fromSupplier(() -> consumer)
                .flatMapCompletable(KafkaConsumer::close);
    }

    private static Map<String, String> kafkaConfig(JsonObject config) {
        return config.getJsonObject("kafka", new JsonObject()).stream()
                .collect(Collectors.toMap(Map.Entry::getKey, entry -> String.valueOf(entry.getValue())));
    }
}
