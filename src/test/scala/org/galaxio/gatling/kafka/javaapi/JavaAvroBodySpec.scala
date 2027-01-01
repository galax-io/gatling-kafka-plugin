package org.galaxio.gatling.kafka.javaapi

import io.gatling.core.check.Check
import io.gatling.core.session.Session
import io.gatling.javaapi.core.CheckBuilder
import org.apache.kafka.common.errors.SerializationException
import org.apache.kafka.common.serialization.{Deserializer, Serde, Serdes}
import org.galaxio.gatling.kafka.Ingredient
import org.galaxio.gatling.kafka.avro4s._
import org.galaxio.gatling.kafka.javaapi.checks.KafkaChecks
import org.galaxio.gatling.kafka.request.KafkaProtocolMessage

import scala.annotation.nowarn
import scala.jdk.CollectionConverters._

/** What `KafkaDsl.avroBody(serde)` of the Java facade does with a reply, run the way `check` of a request-reply runs it. */
@nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
class JavaAvroBodySpec extends munit.FunSuite {

  private val cheese                       = Ingredient("cheese", 70)
  private val serde: Serde[Ingredient]     = serdeAvro4s[Ingredient]
  private val encoded                      = serde.serializer().serialize("ingredients", cheese)
  private val session: Session             = Session("scenario", 1L, null)
  private val nameOf: Ingredient => String = _.name

  private def run(check: CheckBuilder, payload: Array[Byte], state: Session = session): (Session, Option[String]) = {
    val reply              = KafkaProtocolMessage(null, payload, "requests", "ingredients")
    val (checked, failure) = Check.check(reply, state, KafkaChecks.toScalaChecks(List(check).asJava).toList, null)
    (checked, failure.map(_.message))
  }

  private def failureOf(check: CheckBuilder, payload: Array[Byte]): String =
    run(check, payload)._2.getOrElse(fail("the check passed"))

  test("a reply the serde reads passes the check") {
    assertEquals(run(KafkaDsl.avroBody(serde), encoded)._2, None)
  }

  test("the record read from the reply can be transformed and compared") {
    assertEquals(run(KafkaDsl.avroBody(serde).transform[String](nameOf(_)).is("cheese"), encoded)._2, None)
    assert(failureOf(KafkaDsl.avroBody(serde).transform[String](nameOf(_)).is("bread"), encoded).contains("bread"))
  }

  test("the record read from the reply can be compared with a value of the session") {
    val check = KafkaDsl.avroBody(serde).isEL("#{expected}")

    assertEquals(run(check, encoded, session.set("expected", cheese))._2, None)
    assert(run(check, encoded, session.set("expected", Ingredient("bread", 1)))._2.isDefined)
  }

  test("the record read from the reply can be saved to the session") {
    val (checked, failure) = run(KafkaDsl.avroBody(serde).saveAs("reply"), encoded)

    assertEquals(failure, None)
    assertEquals(checked.attributes.get("reply"), Some(cheese))
  }

  test("a reply the serde cannot read is reported with the serde's own error") {
    val broken: Deserializer[String] =
      (_: String, _: Array[Byte]) => throw new SerializationException("outer", new RuntimeException("root"))
    val unreadable                   = Serdes.serdeFrom(Serdes.String().serializer(), broken)

    val message = failureOf(KafkaDsl.avroBody(unreadable), encoded)

    assert(message.contains("SerializationException: outer (caused by RuntimeException: root)"), message)
  }

  test("a reply without a payload has nothing to check") {
    val message = failureOf(KafkaDsl.avroBody(serde), null)

    assert(message.contains("the reply carries no payload"), message)
  }

  test("a check without a serde is refused when it is built") {
    intercept[NullPointerException](KafkaDsl.avroBody[Ingredient](null)): Unit
  }
}
