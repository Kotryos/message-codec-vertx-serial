package dev.kotryos.vertxavro.codec;

import dev.kotryos.vertxavro.order.Order;
import dev.kotryos.vertxavro.order.OrderLineItem;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;
import io.vertx.junit5.VertxExtension;
import io.vertx.junit5.VertxTestContext;
import org.apache.avro.specific.SpecificRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;

@ExtendWith(VertxExtension.class)
class AvroMessageCodecTest {

    @Test
    void lineItemRoundTripsThroughTheCodec() {
        AvroMessageCodec<OrderLineItem> codec = new AvroMessageCodec<>(OrderLineItem.class);
        OrderLineItem original = getSampleLineItem();

        OrderLineItem decoded = roundTrip(codec, original);
        
        assertNotSame(original, decoded);
        assertEquals(original, decoded);
    }

    @Test
    void orderWithNestedLineItemsRoundTripsThroughTheCodec() {
        AvroMessageCodec<Order> codec = new AvroMessageCodec<>(Order.class);
        Order original = sampleOrder();

        Order decoded = roundTrip(codec, original);

        assertNotSame(original, decoded);
        assertEquals(original, decoded);
    }

    @Test
    void transformReturnsADistinctButEqualCopyForLocalDelivery() {
        AvroMessageCodec<Order> codec = new AvroMessageCodec<>(Order.class);
        Order original = sampleOrder();

        Order copy = codec.transform(original);

        assertNotSame(original, copy);
        assertEquals(original, copy);
    }

    @Test
    void orderIsDeliveredOverTheLocalEventBus(Vertx vertx, VertxTestContext testContext) {
        vertx.eventBus().registerDefaultCodec(Order.class, new AvroMessageCodec<>(Order.class));
        vertx.eventBus().<Order>consumer("order.echo", message -> message.reply(message.body()));

        vertx.eventBus().<Order>request("order.echo", sampleOrder())
                .onComplete(testContext.succeeding(reply -> testContext.verify(() -> {
                    assertEquals(sampleOrder(), reply.body());
                    testContext.completeNow();
                })));
    }

    private static <T extends SpecificRecord> T roundTrip(AvroMessageCodec<T> codec, T value) {
        Buffer buffer = Buffer.buffer();
        codec.encodeToWire(buffer, value);
        return codec.decodeFromWire(0, buffer);
    }

    private static OrderLineItem getSampleLineItem() {
        return new OrderLineItem(100L, "pants", 1);
    }

    private static Order sampleOrder() {
        return new Order(1L, "gifts", List.of(
                new OrderLineItem(100L, "shirt", 1),
                new OrderLineItem(200L, "cup", 2)));
    }
}