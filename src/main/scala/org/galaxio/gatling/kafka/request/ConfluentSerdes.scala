package org.galaxio.gatling.kafka.request

import io.confluent.kafka.schemaregistry.client.CachedSchemaRegistryClient
import io.confluent.kafka.serializers.{
  AbstractKafkaSchemaSerDeConfig,
  KafkaAvroDeserializer,
  KafkaAvroDeserializerConfig,
  KafkaAvroSerializer,
}
import io.confluent.kafka.streams.serdes.avro.GenericAvroSerde
import org.apache.avro.generic.GenericRecord
import org.apache.kafka.common.serialization.{Deserializer, Serde, Serializer}

import scala.jdk.CollectionConverters._

/** Every construction of a Confluent Schema Registry type in the Scala sources lives here.
  *
  * The `io.confluent` artifacts are not published to Maven Central and are therefore optional: consumers declare them alongside
  * the Confluent resolver only if they want Schema-Registry-backed Avro. That is only workable if nothing on the path a *plain*
  * simulation takes constructs one of these types, and `Predef` is on every simulation's path.
  *
  * `KafkaSerdesImplicits.avroSerde` and `javaapi.checks.KafkaChecks.avroSerde` are both `def`s delegating to [[newAvroSerde]],
  * so nothing here runs while an entry point initialises. Until 2.0.0 a `LazyGenericAvroSerde` wrapper deferred the
  * construction instead, because the 1.x binary freeze forced `avroSerde` to be a strict `val`.
  *
  * The Java facade still names Confluent types directly in `javaapi.KafkaDsl` and `javaapi.request.expressions.Builders`; those
  * are public signatures under Principle I and cannot move. They are safe because the JVM resolves method descriptors lazily,
  * and `PlainClasspathIsolationSpec` covers them.
  *
  * Contract E1 of `specs/005-classpath-dependency-shedding/contracts/dsl-entry-points.md`.
  */
@deprecated(
  "Will be replaced in gatling-kafka-plugin 3.0.0 by Codec.* and new reply checks. See the Migration Guide.",
  since = "2.3.0",
)
object ConfluentSerdes {

  /** A fresh serde for generic Avro records, resolving schemas through the Schema Registry client configured on the surrounding
    * Kafka properties.
    *
    * A `def`, not a `val`: each caller gets its own instance, because `GenericAvroSerde` carries mutable `configure`/`close`
    * state and the Scala DSL and the Java facade have always held separate ones.
    */
  def newAvroSerde(): Serde[GenericRecord] = new GenericAvroSerde()

  /** Serde for a type whose schema is registered in the Schema Registry at `schemaRegUrl`.
    *
    * A key's schema is looked up under `<topic>-key` and a value's under `<topic>-value`, also when one instance serves both.
    * Schemas are never registered: a record whose schema the registry does not know is refused.
    *
    * The registry client, both serializers and the deserializer are created once, on first use, and shared by all threads. They
    * are asked for on every record, and a new client starts with an empty schema cache, so creating them per call would cost a
    * registry round trip per record.
    *
    * @param schemaRegUrl
    *   comma-separated Schema Registry base URLs; spaces around them are ignored
    */
  def schemaRegistrySerde[T](schemaRegUrl: String): Serde[T] = registrySerde[T](schemaRegUrl, specificRecords = false)

  /** [[schemaRegistrySerde]] that, with `specificRecords`, reads a record as the class generated from its schema. */
  private[kafka] def registrySerde[T](schemaRegUrl: String, specificRecords: Boolean): Serde[T] = new KeyAwareSerde[T] {
    private val urls: List[String] = schemaRegUrl.split(',').toList.map(_.trim).filter(_.nonEmpty)

    private lazy val client: CachedSchemaRegistryClient = new CachedSchemaRegistryClient(urls.asJava, 16)

    private lazy val forKeys: Serializer[T]      = avroSerializer(isKey = true)
    private lazy val forValues: Serializer[T]    = avroSerializer(isKey = false)
    private lazy val forReading: Deserializer[T] = {
      val avro =
        if (specificRecords) {
          val settings = Map[String, Any](
            AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG -> urls.mkString(","),
            KafkaAvroDeserializerConfig.SPECIFIC_AVRO_READER_CONFIG   -> true,
          )
          new KafkaAvroDeserializer(client, settings.asJava)
        } else new KafkaAvroDeserializer(client)
      avro.asInstanceOf[Deserializer[T]] // scalafix:ok DisableSyntax.asInstanceOf
    }

    private def avroSerializer(isKey: Boolean): Serializer[T] = {
      val settings = Map(
        AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG -> urls.mkString(","),
        AbstractKafkaSchemaSerDeConfig.AUTO_REGISTER_SCHEMAS      -> false,
      )
      val avro     = new KafkaAvroSerializer(client)
      avro.configure(settings.asJava, isKey)
      avro.asInstanceOf[Serializer[T]] // scalafix:ok DisableSyntax.asInstanceOf
    }

    override def keySerializer(): Serializer[T] = forKeys

    override def serializer(): Serializer[T] = forValues

    override def deserializer(): Deserializer[T] = forReading
  }
}
