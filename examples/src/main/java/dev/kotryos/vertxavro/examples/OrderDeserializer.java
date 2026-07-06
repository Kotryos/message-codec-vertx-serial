package dev.kotryos.vertxavro.examples;

import dev.kotryos.vertxavro.order.Order;
import org.apache.avro.io.BinaryDecoder;
import org.apache.avro.io.DatumReader;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.specific.SpecificDatumReader;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.Deserializer;

import java.io.IOException;

/**
 * Kafka deserializer for {@link Order}, reusing the very same generated Avro schema the event-bus
 * {@code AvroMessageCodec} uses. One schema and one generated type shared by Kafka and the
 * internal bus, rather than two serialization dialects to keep in step.
 */
public final class OrderDeserializer implements Deserializer<Order> {

    private final DatumReader<Order> reader = new SpecificDatumReader<>(Order.getClassSchema());

    @Override
    public Order deserialize(String topic, byte[] data) {
        if (data == null) {
            return null;
        }
        try {
            BinaryDecoder decoder = DecoderFactory.get().binaryDecoder(data, null);
            return reader.read(null, decoder);
        } catch (IOException e) {
            throw new SerializationException("Failed to Avro-decode Order from topic " + topic, e);
        }
    }
}
