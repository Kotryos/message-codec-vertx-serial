package dev.kotryos.vertxavro.benchmarks;

import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import com.google.protobuf.Parser;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.eventbus.MessageCodec;

import java.io.UncheckedIOException;
import java.util.Objects;

/**
 * The Protobuf counterpart of {@code AvroMessageCodec}, used as the benchmark baseline. Same wire
 * layout (length prefix + binary body) so the comparison measures the serialization libraries, not
 * framing differences.
 *
 * <p>One structural difference worth noting: generated Protobuf messages are immutable, so
 * {@link #transform} can return the value as-is, while Avro records are mutable and must be
 * deep-copied for local delivery.
 *
 * @param <T> the generated Protobuf message type carried by this codec
 */
public final class ProtobufMessageCodec<T extends Message> implements MessageCodec<T, T> {

    private static final byte USER_CODEC_ID = -1;

    private static final int LENGTH_PREFIX_BYTES = Integer.BYTES;

    private final Parser<T> parser;
    private final String name;

    @SuppressWarnings("unchecked")
    public ProtobufMessageCodec(T defaultInstance) {
        Objects.requireNonNull(defaultInstance, "defaultInstance");
        this.parser = (Parser<T>) defaultInstance.getParserForType();
        this.name = "protobuf-" + defaultInstance.getClass().getName();
    }

    @Override
    public void encodeToWire(Buffer buffer, T value) {
        byte[] bytes = value.toByteArray();
        buffer.appendInt(bytes.length);
        buffer.appendBytes(bytes);
    }

    @Override
    public T decodeFromWire(int pos, Buffer buffer) {
        int length = buffer.getInt(pos);
        int from = pos + LENGTH_PREFIX_BYTES;
        try {
            return parser.parseFrom(buffer.getBytes(from, from + length));
        } catch (InvalidProtocolBufferException e) {
            throw new UncheckedIOException("Failed to Protobuf-decode " + name, e);
        }
    }

    @Override
    public T transform(T value) {
        return value;
    }

    @Override
    public String name() {
        return name;
    }

    @Override
    public byte systemCodecID() {
        return USER_CODEC_ID;
    }
}
