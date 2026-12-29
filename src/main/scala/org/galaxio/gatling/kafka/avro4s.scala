package org.galaxio.gatling.kafka

import com.sksamuel.avro4s.{AvroInputStream, AvroOutputStream, Decoder, Encoder, SchemaFor}
import org.apache.avro.Schema
import org.apache.kafka.common.errors.SerializationException
import org.apache.kafka.common.serialization.{Deserializer, Serde, Serdes, Serializer}

import java.io.ByteArrayOutputStream
import scala.util.{Failure, Success, Using}

object avro4s {
  private final class Avro4sGenericSerializer[T: Encoder] extends Serializer[T] {
    override def serialize(topic: String, data: T): Array[Byte] =
      Option(data).map { value =>
        val baos = new ByteArrayOutputStream()
        Using.resource(AvroOutputStream.binary[T].to(baos).build())(_.write(value))
        baos.toByteArray
      }.orNull
  }

  /** An empty payload is not refused up front: it is how a record with no fields is written. */
  private final class Avro4sGenericDeserializer[T: Decoder](schema: Schema) extends Deserializer[T] {
    override def deserialize(topic: String, data: Array[Byte]): T =
      Option(data) match {
        case None =>
          null.asInstanceOf[T] // scalafix:ok DisableSyntax.asInstanceOf
        case Some(bytes) =>
          Using(AvroInputStream.binary[T].from(bytes).build(schema))(_.iterator.next()) match {
            case Success(record) => record
            case Failure(error)  =>
              throw new SerializationException(
                s"Could not read ${schema.getFullName} from topic $topic: the payload is ${bytes.length} bytes",
                error,
              )
          }
      }
  }

  @deprecated(
    "Will be replaced in gatling-kafka-plugin 3.0.0 by Codec.* and new reply checks. See the Migration Guide.",
    since = "2.3.0",
  )
  implicit def serdeAvro4s[T: SchemaFor: Encoder: Decoder]: Serde[T] = {
    val schemaFor = implicitly[SchemaFor[T]]
    Serdes.serdeFrom(
      new Avro4sGenericSerializer[T],
      new Avro4sGenericDeserializer[T](schemaFor.schema),
    )
  }
}
