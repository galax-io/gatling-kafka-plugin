package org.galaxio.gatling.kafka

import org.apache.kafka.common.errors.SerializationException
import org.galaxio.gatling.kafka.avro4s._

import java.io.EOFException

import scala.annotation.nowarn

final case class Ingredient(name: String, grams: Int)
final case class NoFields()

/** The `avro4s` serde: what it reads back, and what it says about a payload it cannot read. */
@nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
class Avro4sSpec extends munit.FunSuite {

  private val serde   = serdeAvro4s[Ingredient]
  private val cheese  = Ingredient("cheese", 70)
  private val encoded = serde.serializer().serialize("ingredients", cheese)

  private def refusal(payload: Array[Byte]): Throwable =
    intercept[Exception](serde.deserializer().deserialize("ingredients", payload))

  test("a record is read back as it was written") {
    assertEquals(serde.deserializer().deserialize("ingredients", encoded), cheese)
  }

  test("a record with no fields is written as no bytes and read back from them") {
    val empty   = serdeAvro4s[NoFields]
    val payload = empty.serializer().serialize("nothing", NoFields())
    assertEquals(payload.length, 0)
    assertEquals(empty.deserializer().deserialize("nothing", payload), NoFields())
  }

  test("null is written and read as null") {
    assert(serde.serializer().serialize("ingredients", null.asInstanceOf[Ingredient]) == null)
    assert(serde.deserializer().deserialize("ingredients", null) == null)
  }

  test("an empty payload is refused with the record, the topic and the size") {
    val error = refusal(Array.emptyByteArray)
    assertEquals(error.getClass.getName, classOf[SerializationException].getName)
    assertEquals(
      error.getMessage,
      "Could not read org.galaxio.gatling.kafka.Ingredient from topic ingredients: the payload is 0 bytes",
    )
    assert(error.getCause.isInstanceOf[EOFException], s"unexpected cause: ${error.getCause}")
  }

  test("a truncated payload is refused with the size it had") {
    val error = refusal(encoded.take(3))
    assertEquals(error.getClass.getName, classOf[SerializationException].getName)
    assertEquals(
      error.getMessage,
      "Could not read org.galaxio.gatling.kafka.Ingredient from topic ingredients: the payload is 3 bytes",
    )
    assert(error.getCause != null)
  }
}
