# Benchmarks

JMH benchmarks comparing [`AvroMessageCodec`](../vertx-avro-codec) against the two realistic
alternatives for structured event-bus payloads:

- **`JsonObjectMessageCodec`** — Vert.x's built-in default for structured messages, the codec most
  Vert.x applications actually use.
- **[`ProtobufMessageCodec`](src/main/java/dev/kotryos/vertxavro/benchmarks/ProtobufMessageCodec.java)** —
  Vert.x core ships no Protobuf event-bus codec (its Protobuf story is gRPC transport and a
  codegen tech preview); the [official how-to](https://how-to.vertx.io/protobuf-eventbus-howto/)
  has you write one, so this module does — with the same length-prefixed framing as the Avro codec,
  making the comparison about the serialization libraries rather than framing.

The payload is the same `Order` with 10 line items in all three encodings: the Avro one from
[`order-schema`](../order-schema), its Protobuf twin from [`order.proto`](src/main/proto/order.proto),
and an equivalent `JsonObject`. Three operations are measured — the three things the event bus ever
asks of a codec:

| operation | when the bus calls it |
| --- | --- |
| `encodeToWire` | clustered send |
| `decodeFromWire` | clustered receive |
| `transform` | local (same-`Vertx`) delivery |

## Run

```shell
mvn -pl benchmarks -am package
java -jar benchmarks/target/benchmarks.jar
```

## Sample results

One machine, one day — treat the ratios as indicative, not the absolute numbers.
(Windows 11, JDK 21, JMH 1.37; average time over 3 JVM forks, each 5×1s measurement iterations
after 5×1s warmup; ± is the 99.9% confidence interval.)

| Benchmark | Avro | JsonObject | Protobuf |
| --- | ---: | ---: | ---: |
| `encodeToWire` (ns/op) | 826 ± 26 | 2159 ± 36 | 291 ± 7 |
| `decodeFromWire` (ns/op) | 798 ± 9 | 2625 ± 152 | 774 ± 15 |
| `transform` (ns/op) | 670 ± 39 | 672 ± 19 | 0.6 |
| wire size (bytes, incl. 4-byte prefix) | 106 | 426 | 154 |

## Reading the numbers

- **Against the Vert.x default (`JsonObject`), Avro wins everything that touches the wire:**
  ~2.7× faster encode, ~3.4× faster decode, and **4× smaller** payloads — JSON re-sends every field
  name as text in every message, while Avro sends none (values in schema order). `transform` is a
  wash: both are mutable structures that must be copied for local delivery.
- **Against Protobuf: encode ~2.7× slower, decode even, payload ~30% smaller.** Generated Protobuf
  messages serialize themselves with precomputed sizes; Avro walks the schema through a generic
  `DatumWriter`. On the wire, Protobuf pays a tag byte per field, Avro pays nothing.
- **`transform` is a structural finding, not a race.** Protobuf messages are immutable, so local
  delivery is a free reference hand-over; Avro records and `JsonObject`s are mutable and must be
  deep-copied (~600ns). If most of your traffic is local, this difference dominates everything
  above.

So against the codec Vert.x gives you by default, typed Avro is strictly better on the wire; against
hand-rolled Protobuf, it trades encode speed for payload size. Neither gap is the reason to pick this
library — the case (see the [root README](../README.md)) is reusing your existing Avro schemas
instead of maintaining a second serialization dialect, and these numbers say that choice costs
nothing over JSON and little over Protobuf.
