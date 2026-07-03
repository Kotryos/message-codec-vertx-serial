# Examples

A single-verticle Kafka → event-bus example for [`vertx-avro-codec`](../vertx-avro-codec), written
in the RxJava 3 style and proven by an integration test over a **real clustered event bus**.

## What it shows

```
   Kafka topic "orders"  (raw Avro bytes)
              │
   OrderVerticle                     — cluster node A: consumes records, decodes Avro Orders,
              │                        sends each Order onto the event bus
   event bus "orders.processed"      — AvroMessageCodec encodes the Order to the wire
              │  ~~~ real TCP hop ~~~
   test consumer                     — cluster node B: decodes the Order from the wire
```

- The same generated `Order`/`OrderLineItem` types (from [`order-schema`](../order-schema)) are used
  on the Kafka topic **and** the event bus — one schema, both transports.
- [`OrderVerticle`](src/main/java/dev/kotryos/vertxavro/examples/OrderVerticle.java) consumes Kafka
  records (decoded by [`OrderDeserializer`](src/main/java/dev/kotryos/vertxavro/examples/OrderDeserializer.java))
  as an RxJava `Flowable` and sends each `Order` onto the bus. Kafka properties and the topic come
  entirely from the deployment config — nothing hard-coded.
- The test runs **two clustered Vert.x nodes** (Hazelcast cluster manager): the verticle on one,
  the test consumer on the other. That detail is the point — for *local* delivery the event bus
  only calls the codec's `transform`, so a cluster hop is the only way to see
  `encodeToWire`/`decodeFromWire` actually run.

## Run the proof

```shell
mvn -pl examples -am verify    # runs the *IT — needs Docker for the Kafka broker
```

[`OrderVerticleIT`](src/test/java/dev/kotryos/vertxavro/examples/OrderVerticleIT.java) starts a
Kafka broker with Testcontainers, forms a two-node Vert.x cluster, deploys `OrderVerticle` on one
node, produces an Avro-encoded `Order` to the topic, and asserts the identical `Order` arrives on
the other node — Kafka-decoded and wire-encoded with the same shared schema.

The test is named `*IT` and bound to Maven Failsafe, so `mvn test` stays fast and Docker-free while
`mvn verify` (and CI) runs the full integration.
