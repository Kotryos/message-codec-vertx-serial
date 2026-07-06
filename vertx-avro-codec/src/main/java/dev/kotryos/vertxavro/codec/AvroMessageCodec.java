package dev.kotryos.vertxavro.codec;

import io.vertx.core.buffer.Buffer;
import io.vertx.core.eventbus.MessageCodec;
import org.apache.avro.Schema;
import org.apache.avro.io.BinaryDecoder;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.DatumReader;
import org.apache.avro.io.DatumWriter;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.io.EncoderFactory;
import org.apache.avro.specific.SpecificData;
import org.apache.avro.specific.SpecificDatumReader;
import org.apache.avro.specific.SpecificDatumWriter;
import org.apache.avro.specific.SpecificRecord;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Objects;

/**
 * A Vert.x event-bus {@link MessageCodec} that serializes Avro {@link SpecificRecord} values to a
 * compact binary form. One codec instance handles a single generated record type — no per-type
 * serialization code is written, because the type's schema (and its Avro reader/writer) come from
 * the generated class itself.
 *
 * @param <T> the Avro generated record type carried by this codec
 */
public final class AvroMessageCodec<T extends SpecificRecord> implements MessageCodec<T, T> {

    private static final byte USER_CODEC_ID = -1;

    private static final int LENGTH_PREFIX_BYTES = Integer.BYTES;

    private final Class<T> type;
    private final Schema schema;
    private final DatumWriter<T> writer;
    private final DatumReader<T> reader;
    private final String name;

    public AvroMessageCodec(Class<T> type) {
        this.type = Objects.requireNonNull(type, "type");
        this.schema = SpecificData.get().getSchema(type);
        this.writer = new SpecificDatumWriter<>(schema);
        this.reader = new SpecificDatumReader<>(schema);
        this.name = "avro-" + type.getName();
    }

    @Override
    public void encodeToWire(Buffer buffer, T value) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        BinaryEncoder encoder = EncoderFactory.get().binaryEncoder(out, null);
        try {
            writer.write(value, encoder);
            encoder.flush();
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to Avro-encode " + type.getName(), e);
        }
        byte[] bytes = out.toByteArray();
        buffer.appendInt(bytes.length);
        buffer.appendBytes(bytes);
    }

    @Override
    public T decodeFromWire(int pos, Buffer buffer) {
        int length = buffer.getInt(pos);
        int from = pos + LENGTH_PREFIX_BYTES;
        byte[] bytes = buffer.getBytes(from, from + length);
        BinaryDecoder decoder = DecoderFactory.get().binaryDecoder(bytes, null);
        try {
            return reader.read(null, decoder);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to Avro-decode " + type.getName(), e);
        }
    }

    @Override
    public T transform(T value) {
        return SpecificData.get().deepCopy(schema, value);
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
