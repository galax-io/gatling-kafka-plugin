package org.galaxio.gatling.kafka.actions

import io.gatling.commons.util.DefaultClock
import io.gatling.commons.validation._
import io.gatling.core.CoreComponents
import io.gatling.core.Predef.stringToExpression
import io.gatling.core.actor.ActorSystem
import io.gatling.core.config.GatlingConfiguration
import io.gatling.core.session.el._
import io.gatling.core.session.{Expression, Session}
import io.gatling.core.stats.{LoggedCrash, RecordingStatsEngine}
import io.netty.channel.DefaultEventLoop
import org.apache.avro.SchemaBuilder
import org.apache.avro.generic.{GenericData, GenericRecord}
import org.apache.kafka.clients.producer.RecordMetadata
import org.apache.kafka.common.errors.SerializationException
import org.apache.kafka.common.serialization.{Deserializer, Serde, Serdes, Serializer}
import org.galaxio.gatling.kafka.Predef.{kafka, stringSerde}
import org.galaxio.gatling.kafka.client.KafkaSender
import org.galaxio.gatling.kafka.protocol.KafkaProtocol.KafkaKeyMatcher
import org.galaxio.gatling.kafka.protocol.{KafkaComponents, KafkaProtocol}
import org.galaxio.gatling.kafka.request.builder.KafkaAttributes
import org.galaxio.gatling.kafka.request.{ConfluentSerdes, KafkaProtocolMessage, SchemaRegistryStub}
import org.galaxio.gatling.kafka.{BuiltRecord, CapturingAction}

import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}
import scala.annotation.nowarn
import scala.concurrent.duration.DurationInt
import scala.reflect.ClassTag

/** How a request is built from its expressions and serializers, up to the record handed to the sender.
  *
  * No Kafka is involved: the subject is what `sendRequest` returns and which key and value bytes it sends. A string of the DSL
  * is compiled to an expression before it gets here, so what an expression yields is data and is sent as it is.
  */
@nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
class KafkaActionSpec extends munit.FunSuite {

  private val OuterAndCause = "SerializationException: outer (caused by RuntimeException: root)"

  private final class CapturingSender extends KafkaSender {
    private val captured                       = new AtomicReference(Vector.empty[KafkaProtocolMessage])
    def messages: Vector[KafkaProtocolMessage] = captured.get()

    override def send(protocolMessage: KafkaProtocolMessage)(
        onSuccess: RecordMetadata => Unit,
        onFailure: Throwable => Unit,
    ): Unit = { captured.updateAndGet(_ :+ protocolMessage); () }

    override def close(): Unit = ()
  }

  private def serdeOf[T](underlying: Serde[T])(serialize: T => Array[Byte]): Serde[T] = {
    val serializer: Serializer[T] = (_: String, data: T) => serialize(data)
    Serdes.serdeFrom(serializer, underlying.deserializer())
  }

  private def failing[T](underlying: Serde[T]): Serde[T] =
    serdeOf(underlying)(_ => throw new SerializationException("outer", new RuntimeException("root")))

  /** A serde that cannot even create its serializer, as one with an unusable registry address. */
  private def withoutSerializer[T]: Serde[T] = new Serde[T] {
    override def serializer(): Serializer[T]     =
      throw new SerializationException("outer", new RuntimeException("root"))
    override def deserializer(): Deserializer[T] = throw new UnsupportedOperationException
  }

  private final class Rig(actorSystem: ActorSystem) {
    val statsEngine = new RecordingStatsEngine
    val sender      = new CapturingSender
    val next        = new CapturingAction

    def action[K: ClassTag, V: ClassTag](
        value: Expression[V],
        valueSerde: Serde[V],
        key: Option[(Expression[K], Serde[K])] = None,
    ): KafkaRequestAction[K, V] = {
      val coreComponents =
        new CoreComponents(
          actorSystem,
          null,
          null,
          None,
          statsEngine,
          new DefaultClock,
          null,
          GatlingConfiguration.loadForTest(),
        )
      new KafkaRequestAction[K, V](
        KafkaComponents(coreComponents, KafkaProtocol(Map.empty, Map.empty, 60.seconds, KafkaKeyMatcher), None, sender),
        KafkaAttributes[K, V](
          requestName = _ => "publish".success,
          producerTopic = _ => "topic".success,
          consumerTopic = None,
          key = key.map(_._1),
          value = value,
          headers = None,
          keySerde = key.map(_._2),
          valueSerde = valueSerde,
          checks = Nil,
        ),
        coreComponents,
        next,
        None,
      )
    }

    /** Key and value of every record sent, as text. */
    def sent: Vector[(Option[String], Option[String])] =
      sender.messages.map(m => (Option(m.key).map(new String(_)), Option(m.value).map(new String(_))))
  }

  private def withRig(body: Rig => Unit): Unit = {
    val actorSystem = new ActorSystem()
    try body(new Rig(actorSystem))
    finally actorSystem.close()
  }

  private val session: Session = Session("scenario", 1L, null)

  /** What `sendRequest` did: returned, or let an exception out. */
  private def built(action: KafkaRequestAction[_, _], session: Session = session): Either[Throwable, Validation[Unit]] =
    try Right(action.sendRequest(session))
    catch { case error: Throwable => Left(error) }

  private val Built: Either[Throwable, Validation[Unit]]                    = Right(().success)
  private def refused(message: String): Either[Throwable, Validation[Unit]] = Right(message.failure)

  private val body: Expression[Array[Byte]] = _ => "body".getBytes.success

  /** Runs the action as a scenario does and requires one build failure, nothing sent and one failed user moving on. */
  private def assertBuildFailure(action: Rig => KafkaRequestAction[_, _]): Unit = withRig { rig =>
    val eventLoop = new DefaultEventLoop
    try {
      action(rig) ! Session("scenario", 1L, eventLoop)
      val deadline = System.nanoTime() + 5.seconds.toNanos
      while (rig.next.sessions.isEmpty && System.nanoTime() < deadline) Thread.sleep(10)
      Thread.sleep(100)

      assertEquals(rig.statsEngine.crashes.get(), Vector(LoggedCrash("publish", OuterAndCause)))
      assertEquals(rig.statsEngine.responses.get(), Vector.empty)
      assertEquals(rig.sender.messages, Vector.empty)
      assertEquals(rig.next.sessions.map(_.isFailed), Vector(true))
    } finally {
      eventLoop.shutdownGracefully(0L, 1L, TimeUnit.SECONDS)
      ()
    }
  }

  test("a value serializer that throws fails the build of the request, not the action") {
    assertBuildFailure(_.action[String, String](_ => "body".success, failing(Serdes.String())))
    assertBuildFailure(_.action[String, Array[Byte]](body, failing(Serdes.ByteArray())))
  }

  test("a key serializer that throws fails the build of the request, not the action") {
    val text: Expression[String]              = _ => "key".success
    val number: Expression[java.lang.Integer] = _ => Integer.valueOf(7).success
    assertBuildFailure(_.action(body, Serdes.ByteArray(), Some(text -> failing(Serdes.String()))))
    assertBuildFailure(_.action(body, Serdes.ByteArray(), Some(number -> failing(Serdes.Integer()))))
  }

  /** Sends a request whose key expression yields null, and returns how often the key serializer was asked. */
  private def keySerializerCalls[K >: Null: ClassTag](underlying: Serde[K]): Int = {
    val calls = new AtomicInteger(0)
    withRig { rig =>
      val nullKey: Expression[K] = _ => (null: K).success
      val counting               = serdeOf(underlying) { key => calls.incrementAndGet(); key.toString.getBytes }

      assertEquals(built(rig.action(body, Serdes.ByteArray(), Some(nullKey -> counting))), Built)
      assertEquals(rig.sent, Vector((None, Some("body"))))
    }
    calls.get()
  }

  test("a key expression that yields null sends a keyless record without asking the key serializer") {
    assertEquals(keySerializerCalls(Serdes.String()), 0)
    assertEquals(keySerializerCalls(Serdes.Integer()), 0)
  }

  test("a string key and value are resolved as expressions and serialized") {
    withRig { rig =>
      val action = rig.action[String, String](
        "body-#{id}".el[String],
        Serdes.String(),
        Some("key-#{id}".el[String] -> Serdes.String()),
      )

      assertEquals(built(action, session.set("id", "42")), Built)
      assertEquals(rig.sent, Vector((Some("key-42"), Some("body-42"))))
    }
  }

  /** The record of a request whose key and value are both `text`, produce-only and request-reply. */
  private def records(text: Expression[String]): Vector[Either[Throwable, Validation[BuiltRecord]]] = {
    val filled = session.set("id", "42").set("raw", "a #{id} b")
    Vector(
      kafka("r").topic("topic").send[String, String](text, text).build,
      kafka("r").requestReply.requestTopic("topic").replyTopic("reply").send[String, String](text, text),
    ).map(request =>
      try Right(BuiltRecord.of(request, filled))
      catch { case error: ElParserException => Left(error) },
    )
  }

  private def both(text: Option[String]): Vector[Either[Throwable, Validation[BuiltRecord]]] =
    Vector.fill(2)(Right(BuiltRecord("topic", text, text).success))

  test("a session value holding an expression is sent as it is") {
    assertEquals(records("#{raw}"), both(Some("a #{id} b")))
  }

  test("an escaped expression is sent as text") {
    assertEquals(records("\\#{id}"), both(Some("#{id}")))
  }

  test("a string returned by a function is sent as it is, whatever it holds") {
    for (text <- Seq("k-#{id}", "x #{nope} y", "x #{ y"))
      assertEquals(records(_ => text.success), both(Some(text)))
  }

  test("a function returning null sends no key and a null value") {
    assertEquals(records(_ => (null: String).success), both(None))
  }

  test("a non-string key and value go through their own serializers") {
    withRig { rig =>
      val number: Expression[java.lang.Integer] = _ => Integer.valueOf(7).success
      val action                                = rig.action(
        number,
        serdeOf(Serdes.Integer())(n => s"value-$n".getBytes),
        Some(number -> serdeOf(Serdes.Integer())(n => s"key-$n".getBytes)),
      )

      assertEquals(built(action), Built)
      assertEquals(rig.sent, Vector((Some("key-7"), Some("value-7"))))
    }
  }

  test("a null non-string value reaches its serializer and is sent as null") {
    withRig { rig =>
      val seen   = new AtomicReference(Vector.empty[Array[Byte]])
      val serde  = serdeOf(Serdes.ByteArray()) { data => seen.updateAndGet(_ :+ data); data }
      val action = rig.action[String, Array[Byte]](_ => (null: Array[Byte]).success, serde)

      assertEquals(built(action), Built)
      assertEquals(seen.get(), Vector[Array[Byte]](null))
      assertEquals(rig.sent, Vector((None, None)))
    }
  }

  test("a string key naming a null attribute fails the build with Gatling's own message") {
    withRig { rig =>
      val action = rig.action(body, Serdes.ByteArray(), Some("#{k}".el[String] -> Serdes.String()))

      assertEquals(built(action, session.set("k", null)), refused("Attribute k's value is null"))
      assertEquals(rig.sent, Vector.empty)
    }
  }

  test("a string value whose serializer throws is refused with the error and its cause") {
    withRig { rig =>
      val action = rig.action[String, String](_ => "body".success, failing(Serdes.String()))
      assertEquals(built(action), refused(OuterAndCause))
      assertEquals(rig.sent, Vector.empty)
    }
  }

  test("a non-string value whose serializer throws is refused with the error and its cause") {
    withRig { rig =>
      assertEquals(built(rig.action[String, Array[Byte]](body, failing(Serdes.ByteArray()))), refused(OuterAndCause))
      assertEquals(rig.sent, Vector.empty)
    }
  }

  test("a string key whose serializer throws is refused with the error and its cause") {
    withRig { rig =>
      val key: Expression[String] = _ => "key".success
      assertEquals(built(rig.action(body, Serdes.ByteArray(), Some(key -> failing(Serdes.String())))), refused(OuterAndCause))
      assertEquals(rig.sent, Vector.empty)
    }
  }

  test("a non-string key whose serializer throws is refused with the error and its cause") {
    withRig { rig =>
      val key: Expression[java.lang.Integer] = _ => Integer.valueOf(7).success
      assertEquals(built(rig.action(body, Serdes.ByteArray(), Some(key -> failing(Serdes.Integer())))), refused(OuterAndCause))
      assertEquals(rig.sent, Vector.empty)
    }
  }

  test("a string key expression that yields null builds a record with a null key") {
    withRig { rig =>
      val key: Expression[String] = _ => (null: String).success
      assertEquals(built(rig.action(body, Serdes.ByteArray(), Some(key -> Serdes.String()))), Built)
      assertEquals(rig.sent, Vector((None, Some("body"))))
    }
  }

  test("a non-string key expression that yields null builds a record with a null key") {
    withRig { rig =>
      val key: Expression[java.lang.Integer] = _ => (null: java.lang.Integer).success
      val serde                              = serdeOf(Serdes.Integer())(_.toString.getBytes)
      assertEquals(built(rig.action(body, Serdes.ByteArray(), Some(key -> serde))), Built)
      assertEquals(rig.sent, Vector((None, Some("body"))))
    }
  }

  test("a serde that cannot create its serializer is refused like a serializer that throws") {
    withRig { rig =>
      val key: Expression[java.lang.Integer] = _ => Integer.valueOf(7).success
      assertEquals(built(rig.action[String, Array[Byte]](body, withoutSerializer)), refused(OuterAndCause))
      assertEquals(
        built(rig.action(body, Serdes.ByteArray(), Some(key -> withoutSerializer[java.lang.Integer]))),
        refused(OuterAndCause),
      )
      assertEquals(rig.sent, Vector.empty)
    }
  }

  test("one registry serde looks a key up under the key subject and a value under the value subject") {
    val schema = SchemaBuilder.record("Order").fields().requiredString("id").endRecord()
    val order  = new GenericData.Record(schema)
    order.put("id", "one")
    SchemaRegistryStub.using(Seq(schema)) { registry =>
      withRig { rig =>
        val serde                                 = ConfluentSerdes.schemaRegistrySerde[GenericRecord](registry.url)
        val expression: Expression[GenericRecord] = _ => order.success
        assertEquals(built(rig.action(expression, serde, Some(expression -> serde))), Built)
        assertEquals(registry.requests, Vector("POST /subjects/topic-key", "POST /subjects/topic-value"))
      }
    }
  }

  test("a fatal error thrown by a serializer is not turned into a refusal") {
    withRig { rig =>
      val fatal = new LinkageError("fatal")
      val serde = serdeOf(Serdes.ByteArray())(_ => throw fatal)
      assertEquals(built(rig.action[String, Array[Byte]](body, serde)), Left(fatal))
      assertEquals(rig.sent, Vector.empty)
    }
  }
}
