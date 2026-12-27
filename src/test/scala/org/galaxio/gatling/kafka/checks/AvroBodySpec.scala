package org.galaxio.gatling.kafka.checks

import io.gatling.commons.validation.{Failure, Success, Validation}
import io.gatling.core.Predef._
import io.gatling.core.check.CheckResult
import org.apache.kafka.common.errors.SerializationException
import org.apache.kafka.common.serialization.{Deserializer, Serde, Serdes}
import org.galaxio.gatling.kafka.Predef._
import org.galaxio.gatling.kafka.avro4s._
import org.galaxio.gatling.kafka.request.KafkaProtocolMessage
import org.galaxio.gatling.kafka.{Ingredient, KafkaCheck}

import scala.annotation.nowarn

/** What `avroBody` reports about a reply, which is the text a user sees in the failure of the request. */
@nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
class AvroBodySpec extends munit.FunSuite {

  private val cheese               = Ingredient("cheese", 70)
  private val encoded              = serdeAvro4s[Ingredient].serializer().serialize("ingredients", cheese)
  private val session              = io.gatling.core.session.Session("scenario", 1L, null)
  private val isCheese: KafkaCheck = avroBody[Ingredient].find.is(cheese)

  private def outcome(check: KafkaCheck, payload: Array[Byte]): Validation[CheckResult] =
    check.check(KafkaProtocolMessage(null, payload, "requests", "ingredients"), session, new java.util.HashMap[Any, Any])

  private def assertCrashedWith(result: Validation[CheckResult], error: String): Unit = result match {
    case Failure(message) => assert(message.contains(s"extraction crashed: $error"), message)
    case Success(value)   => fail(s"expected a failure, got $value")
  }

  test("a reply that can be read passes the check") {
    assert(outcome(isCheese, encoded).isInstanceOf[Success[_]])
  }

  for ((name, payload) <- Seq("an empty" -> Array.emptyByteArray, "a truncated" -> encoded.take(3)))
    test(s"$name reply is reported with the record, the topic, the size and the cause") {
      assertCrashedWith(
        outcome(isCheese, payload),
        "SerializationException: Could not read org.galaxio.gatling.kafka.Ingredient from topic ingredients: " +
          s"the payload is ${payload.length} bytes (caused by EOFException",
      )
    }

  test("the error of any other serde is reported with its own text and its cause") {
    val broken: Deserializer[String]  =
      (_: String, _: Array[Byte]) => throw new SerializationException("outer", new RuntimeException("root"))
    implicit val serde: Serde[String] = Serdes.serdeFrom(Serdes.String().serializer(), broken)
    val check: KafkaCheck             = avroBody[String](serde).find.is("any")

    assertCrashedWith(outcome(check, encoded), "SerializationException: outer (caused by RuntimeException: root)")
  }
}
