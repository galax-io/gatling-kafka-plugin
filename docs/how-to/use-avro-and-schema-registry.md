# How to test Kafka topics with Avro and Confluent Schema Registry

Serialize and deserialize Avro payloads using `avro4s` (Scala case classes), Confluent Schema Registry serdes, or custom Kafka `Serde` / `Serializer` + `Deserializer` implementations.

First, add the optional `avro4s` or Confluent dependencies required for your chosen approach as shown in [How to install gatling-kafka-plugin](install-plugin.md).

## Option 1: Scala case classes with `avro4s`

Import `org.galaxio.gatling.kafka.avro4s._` alongside `org.galaxio.gatling.kafka.Predef._`.

```scala
import io.gatling.core.Predef._
import org.apache.kafka.clients.producer.ProducerConfig
import org.galaxio.gatling.kafka.Predef._
import org.galaxio.gatling.kafka.avro4s._

case class Ingredient(name: String, sugar: Double, fat: Double)

val kafkaConf = kafka.properties(
  ProducerConfig.BOOTSTRAP_SERVERS_CONFIG -> "localhost:9093",
  ProducerConfig.ACKS_CONFIG              -> "1",
)

val scn = scenario("Avro4s")
  .exec(
    kafka("send avro")
      .topic("ingredients")
      .send[String, Ingredient]("key-1", Ingredient("Cheese", 0d, 70d))
  )
```

To check an `avro4s` reply in a request-reply scenario, pass `avroBody[Ingredient]`:

```scala
kafka("rr avro4s").requestReply
  .requestTopic("ingredients.in")
  .replyTopic("ingredients.out")
  .send[String, Ingredient]("key-1", Ingredient("Cheese", 0d, 70d))
  .check(avroBody[Ingredient].is(Ingredient("Cheese", 0d, 70d)))
```

## Option 2: Confluent Schema Registry in Scala

`avroSerde[T](url)` gives a `Serde[T]` for a class generated from an Avro schema, or for `GenericRecord`, with nothing else to configure. It looks schemas up and never registers them, so [register the schemas](#register-the-schemas) first. A generated class also has to be [trusted by Avro](#trust-your-generated-classes).

```scala
implicit val orders: Serde[Order] = avroSerde[Order]("http://localhost:9094")

kafka("send order").topic("orders").send[String, Order]("key-1", new Order("42"))
```

For `GenericRecord`, name your value `avroSerde`. It then hides the plugin's unconfigured `avroSerde`; under any other name the compiler reports the two as ambiguous. It hides the factory too, so in the same class call the factory by its full name, `org.galaxio.gatling.kafka.Predef.avroSerde[...]`.

```scala
implicit val avroSerde: Serde[GenericRecord] =
  org.galaxio.gatling.kafka.Predef.avroSerde[GenericRecord]("http://localhost:9094")
```

`import org.galaxio.gatling.kafka.avro4s._` and an implicit `schemaRegUrl` make a case class ambiguous between `serdeClass` and `avro4s`; `avroSerde[T](url)` needs no implicit URL.

For a type of your own, such as a case class, provide an `implicit val schemaRegUrl: String` (comma-separated URLs are supported, with or without spaces) so `Predef.serdeClass` resolves for your payload type, or define a custom `implicit val serde: Serde[MyType]` wrapping `KafkaAvroSerializer` / `KafkaAvroDeserializer`.

```scala
import io.confluent.kafka.schemaregistry.client.CachedSchemaRegistryClient
import io.confluent.kafka.serializers.{KafkaAvroDeserializer, KafkaAvroSerializer}
import org.apache.avro.Schema
import org.apache.avro.generic.{GenericData, GenericRecord}
import org.apache.kafka.common.serialization.{Deserializer, Serde, Serializer}
import org.galaxio.gatling.kafka.Predef._
import scala.jdk.CollectionConverters._

implicit val schemaRegUrl: String = "http://localhost:9094"

case class MyAvroClass(name: String, sugar: Double, fat: Double)

val schema: Schema = new Schema.Parser().parse(
  """{"type":"record","name":"MyAvroClass","namespace":"example",
    |"fields":[{"name":"name","type":"string"},{"name":"sugar","type":"double"},{"name":"fat","type":"double"}]}"""
    .stripMargin
)

val serdeConfig = Map[String, Any]("schema.registry.url" -> schemaRegUrl, "auto.register.schemas" -> true).asJava
val ser = new KafkaAvroSerializer(new CachedSchemaRegistryClient(schemaRegUrl.split(',').toList.asJava, 16), serdeConfig)
val de  = new KafkaAvroDeserializer(new CachedSchemaRegistryClient(schemaRegUrl.split(',').toList.asJava, 16), serdeConfig)

implicit val mySerde: Serde[MyAvroClass] = new Serde[MyAvroClass] {
  override def serializer(): Serializer[MyAvroClass] = (topic: String, data: MyAvroClass) => {
    val record = new GenericData.Record(schema)
    record.put("name", data.name)
    record.put("sugar", data.sugar)
    record.put("fat", data.fat)
    ser.serialize(topic, record)
  }

  override def deserializer(): Deserializer[MyAvroClass] = (topic: String, bytes: Array[Byte]) =>
    de.deserialize(topic, bytes) match {
      case null             => null
      case r: GenericRecord =>
        MyAvroClass(r.get("name").toString, r.get("sugar").asInstanceOf[Double], r.get("fat").asInstanceOf[Double])
      case other            => sys.error(s"Unexpected type: ${other.getClass.getName}")
    }
}
```

Pass `"auto.register.schemas" -> true` and `"schema.registry.url"` in the config map when constructing `KafkaAvroSerializer` with a `SchemaRegistryClient`; constructed with a client alone, `KafkaAvroSerializer` does not register unknown schemas.

If you use `Predef.avroSerde` (`Serde[GenericRecord]`) for `avroBody[GenericRecord]`, configure it before running the scenario:

```scala
avroSerde.configure(Map("schema.registry.url" -> "http://localhost:9094").asJava, false)
```

### Register the schemas

`avroSerde[T](url)`, `Predef.serdeClass` and `ConfluentSerdes.schemaRegistrySerde` do not register schemas. Before the run, register each schema under the subject of the topic you send to:

- the value's schema under `<topic>-value`;
- if the key is Avro too, the key's schema under `<topic>-key`.

The registry is searched for exactly the schema of what you send. For a generated class that is `Order.getClassSchema()`. A class generated with `stringType=String` (the default of the Gradle Avro plugin) has `"avro.java.string": "String"` in that schema, so a `.avsc` without it does not match: register the class schema, or generate the class with `CharSequence` strings.

```bash
curl -X POST http://localhost:9094/subjects/orders-key/versions \
  -H 'Content-Type: application/vnd.schemaregistry.v1+json' \
  -d '{"schema": "{\"type\":\"record\",\"name\":\"OrderKey\",\"fields\":[{\"name\":\"id\",\"type\":\"string\"}]}"}'
```

If a request is not sent because its schema is not found, see [How to diagnose request-reply timeouts, rejections, and offset issues](troubleshoot-failures.md#requests-with-avro-are-not-sent-and-errors-says-the-subject-is-not-found).

### Trust your generated classes

Avro 1.12.2, which the plugin brings, refuses a generated class it was not told to trust, when writing it and when reading it: `SecurityException: Forbidden <class>! This class is not trusted to be included in Avro schemas`. The plugin does not change that setting. Name the packages of your generated classes in the JVM that runs Gatling, separated by commas. `GenericRecord` needs nothing.

sbt:

```scala
Gatling / javaOptions += "-Dorg.apache.avro.SERIALIZABLE_PACKAGES=com.example.avro"
```

Maven, in the configuration of `gatling-maven-plugin`:

```xml
<jvmArgs>
  <jvmArg>-Dorg.apache.avro.SERIALIZABLE_PACKAGES=com.example.avro</jvmArg>
</jvmArgs>
```

Gradle (Kotlin DSL):

```kotlin
gatling {
    jvmArgs = jvmArgs + "-Dorg.apache.avro.SERIALIZABLE_PACKAGES=com.example.avro"
}
```

## Option 3: Confluent Schema Registry in Java and Kotlin

`KafkaDsl.avroSerde(url, type)` gives a `Serde` for a class generated from an Avro schema, or for `GenericRecord`, with nothing else to configure. It looks schemas up and never registers them, so [register the schemas](#register-the-schemas) first. A generated class also has to be [trusted by Avro](#trust-your-generated-classes).

```java
Serde<Order> orders = avroSerde("http://localhost:9094", Order.class);

kafka("RequestReply")
    .requestReply()
    .requestTopic("orders")
    .replyTopic("orders-reply")
    .send("key", new Order("42"), String.class, Order.class, orders.serializer(), orders.deserializer())
    .check(avroBody(orders).transform(order -> order.getId().toString()).is("42"));
```

To write the serde yourself instead, for example to register schemas from the test, construct a `CachedSchemaRegistryClient`, pass `Serializer<GenericRecord>` and `Deserializer<GenericRecord>` (or use `KafkaDsl.avro(...)` with `ExpressionBuilder`), and pass a `GenericRecord` payload. A plain Java/Kotlin POJO is rejected by `KafkaAvroSerializer`.

### Java

```java
var client = new CachedSchemaRegistryClient(List.of("http://localhost:9094"), 16);
var serdeConfig = Map.<String, Object>of(
    "schema.registry.url", "http://localhost:9094",
    "auto.register.schemas", true
);
var avroSer = new KafkaAvroSerializer(client, serdeConfig);
var avroDe  = new KafkaAvroDeserializer(client, serdeConfig);

Serializer<GenericRecord> ser = new Serializer<>() {
    @Override public byte[] serialize(String topic, GenericRecord data) {
        return avroSer.serialize(topic, data);
    }
};
Deserializer<GenericRecord> de = new Deserializer<>() {
    @Override public GenericRecord deserialize(String topic, byte[] data) {
        return (GenericRecord) avroDe.deserialize(topic, data);
    }
};

kafka("RequestReply")
    .requestReply()
    .requestTopic("ex.java.avrorr.t")
    .replyTopic("ex.java.avrorr.t")
    .send("key", ingredient(), String.class, GenericRecord.class, ser, de);
```

To check the reply, pass a `Serde` that reads it to `KafkaDsl.avroBody`, and turn the record into the value to compare:

```java
kafka("RequestReply")
    .requestReply()
    .requestTopic("ex.java.avrorr.t")
    .replyTopic("ex.java.avrorr.t")
    .send("key", ingredient(), String.class, GenericRecord.class, ser, de)
    .check(
        avroBody(avroSerde("http://localhost:9094", GenericRecord.class))
            .transform(record -> record.get("name").toString())
            .is("Cheese"));
```

Without a condition the check only requires the reply to be readable. A reply without a value, or one the `Serde` cannot read, fails the request even with `optional()` or `withDefault(...)`. Kotlin calls the same method.

See the complete runnable examples in [Scala Avro4s](../../examples/scala/src/test/scala/org/galaxio/examples/scalaapi/Avro4sSimulation.scala), [Scala Request-Reply Avro](../../examples/scala/src/test/scala/org/galaxio/examples/scalaapi/AvroClassWithRequestReplySimulation.scala), [Java Request-Reply Avro](../../examples/java/src/test/java/org/galaxio/examples/javaapi/AvroClassWithRequestReplySimulation.java), and [Kotlin Request-Reply Avro](../../examples/kotlin/src/gatling/kotlin/org/galaxio/examples/kotlinapi/AvroClassWithRequestReplySimulation.kt).

## Download schemas with sbt

If you manage Avro schemas with [sbt-schema-registry-plugin](https://github.com/galax-io/sbt-schema-registry-plugin), version 2 runs on sbt 2.

Add it to `project/plugins.sbt`:

```scala
resolvers += "Confluent" at "https://packages.confluent.io/maven/"

addSbtPlugin("org.galaxio" % "sbt-schema-registry-plugin" % "2.0.0")
```

Name the registry and the subjects in `build.sbt`:

```scala
schemaRegistryUrls     := Seq("http://localhost:9094")
schemaRegistrySubjects := Seq(RegistrySubject.latest("orders-value"))
```

Download them:

```bash
sbt schemaRegistryDownload
```

The files are written under `target`, in a `schemas` folder. On sbt 1, stay on [version 1.13.0](https://github.com/galax-io/sbt-schema-registry-plugin/tree/release/1.13.0).
