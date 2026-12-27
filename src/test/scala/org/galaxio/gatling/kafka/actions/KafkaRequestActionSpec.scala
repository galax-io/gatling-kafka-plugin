package org.galaxio.gatling.kafka.actions

import io.gatling.commons.stats.{KO, OK, Status}
import io.gatling.commons.util.Clock
import io.gatling.commons.validation._
import io.gatling.core.CoreComponents
import io.gatling.core.actor.{ActorRef, ActorSystem}
import io.gatling.core.config.GatlingConfiguration
import io.gatling.core.controller.throttle.Throttler
import io.gatling.core.session.{GroupedSession, Session}
import io.gatling.core.stats.{LoggedResponse, RecordingStatsEngine}
import io.netty.channel.{DefaultEventLoop, EventLoop}
import org.apache.kafka.clients.producer.{ProducerConfig, RecordMetadata}
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.serialization.{ByteArraySerializer, Serdes}
import org.galaxio.gatling.kafka.{CapturingAction, LoadThrottler}
import org.galaxio.gatling.kafka.client.KafkaSender
import org.galaxio.gatling.kafka.protocol.KafkaProtocol.KafkaKeyMatcher
import org.galaxio.gatling.kafka.protocol.{KafkaComponents, KafkaProtocol}
import org.galaxio.gatling.kafka.request.KafkaProtocolMessage
import org.galaxio.gatling.kafka.request.builder.KafkaAttributes

import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicLong
import scala.annotation.nowarn
import scala.concurrent.duration.DurationInt

/** A publish that waits for no reply ends exactly once: one entry in the report and one step forward for the virtual user,
  * whichever way the producer signals its outcome and whether or not the load is throttled.
  *
  * The producer that throws is a real one, closed before use. A controlled sender stands in only where the subject is how the
  * action combines signals, which a producer cannot be made to order. Refusals that need a broker are in `RequestOutcomeSpec`.
  */
@nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
class KafkaRequestActionSpec extends munit.FunSuite {

  private type OnSuccess = RecordMetadata => Unit
  private type OnFailure = Throwable => Unit

  private val Publishes   = 100
  private val StepMillis  = 500L
  private val Group       = List("orders-flow")
  private val brokerFault = new IllegalStateException("broker gone")
  private val metadata    = new RecordMetadata(new TopicPartition("topic", 0), 0L, 0, 0L, 0, 0)

  /** Advances by `StepMillis` on every reading, so an interval read at its two ends is exactly one step. */
  private final class SteppingClock extends Clock {
    private val now              = new AtomicLong(0L)
    override def nowMillis: Long = now.addAndGet(StepMillis)
  }

  private final class ControlledSender(onSend: (OnSuccess, OnFailure) => Unit) extends KafkaSender {
    override def send(protocolMessage: KafkaProtocolMessage)(onSuccess: OnSuccess, onFailure: OnFailure): Unit =
      onSend(onSuccess, onFailure)
    override def close(): Unit                                                                                 = ()
  }

  private def closedProducer(): KafkaSender = {
    val sender = KafkaSender(
      Map(
        ProducerConfig.BOOTSTRAP_SERVERS_CONFIG      -> "localhost:9092",
        ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG   -> classOf[ByteArraySerializer].getName,
        ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG -> classOf[ByteArraySerializer].getName,
      ),
    )
    sender.close()
    sender
  }

  private final class Rig(val actorSystem: ActorSystem, val eventLoop: EventLoop) {
    val statsEngine = new RecordingStatsEngine
    val next        = new CapturingAction

    def action(
        sender: KafkaSender,
        throttler: Option[ActorRef[Throttler.Command]] = None,
    ): KafkaRequestAction[Array[Byte], Array[Byte]] = {
      val coreComponents = new CoreComponents(
        actorSystem,
        null,
        null,
        None,
        statsEngine,
        new SteppingClock,
        null,
        GatlingConfiguration.loadForTest(),
      )
      new KafkaRequestAction[Array[Byte], Array[Byte]](
        KafkaComponents(coreComponents, KafkaProtocol(Map.empty, Map.empty, 60.seconds, KafkaKeyMatcher), None, sender),
        KafkaAttributes[Array[Byte], Array[Byte]](
          requestName = _ => "publish".success,
          producerTopic = _ => "topic".success,
          consumerTopic = None,
          key = None,
          value = _ => "body".getBytes.success,
          headers = None,
          keySerde = None,
          valueSerde = Serdes.ByteArray(),
          checks = Nil,
        ),
        coreComponents,
        next,
        throttler,
      )
    }

    def user(id: Long): Session = Session("scenario", id, eventLoop)

    def groupedUser: Session = GroupedSession.enter(user(1L), Group.head, 0L)

    def responses: Vector[LoggedResponse] = statsEngine.responses.get()

    def intervals: Vector[Long] = responses.map(response => response.endTimestamp - response.startTimestamp)

    def groupTimes: Vector[Map[List[String], Int]] = next.sessions.map(GroupedSession.cumulated)

    /** Waits for `count` virtual users to be advanced, then long enough for one too many to show up. */
    def settle(count: Int): Unit = {
      val deadline = System.nanoTime() + 5.seconds.toNanos
      while (next.sessions.size < count && System.nanoTime() < deadline) Thread.sleep(10)
      Thread.sleep(200)
    }
  }

  private def withRig(body: Rig => Unit): Unit = {
    val actorSystem = new ActorSystem()
    val eventLoop   = new DefaultEventLoop
    try body(new Rig(actorSystem, eventLoop))
    finally {
      eventLoop.shutdownGracefully(0L, 1L, TimeUnit.SECONDS)
      actorSystem.close()
    }
  }

  private def assertEachUserFailedOnce(rig: Rig): Unit = {
    assertEquals(rig.responses.size, Publishes, "every publish must be reported once")
    assertEquals(rig.responses.map(r => (r.requestName, r.status)).distinct, Vector("publish" -> (KO: Status)))
    assertEquals(
      rig.responses.flatMap(_.message).distinct,
      Vector(
        "Failed to send request to Kafka broker: IllegalStateException: " +
          "Cannot perform operation after producer has been closed",
      ),
    )
    assertEquals(rig.next.sessions.map(_.userId).sorted, (1L to Publishes.toLong).toVector, "each user moves on once")
    assert(rig.next.sessions.forall(_.isFailed), "and moves on as failed")
    assertEquals(rig.statsEngine.crashes.get(), Vector.empty)
  }

  test("publishes through a closed producer are each reported once under throttling") {
    withRig { rig =>
      val action = rig.action(closedProducer(), Some(LoadThrottler.start(rig.actorSystem, requestsPerSecond = 200)))
      (1 to Publishes).foreach(id => action.sendRequest(rig.user(id.toLong)))
      rig.settle(Publishes)

      assertEachUserFailedOnce(rig)
    }
  }

  test("publishes through a closed producer are each reported once without throttling") {
    withRig { rig =>
      val action = rig.action(closedProducer())
      (1 to Publishes).foreach(id => action ! rig.user(id.toLong))
      rig.settle(Publishes)

      assertEachUserFailedOnce(rig)
    }
  }

  test("a failure is reported the same whether the producer throws it or calls back with it") {
    def reported(
        onSend: OnFailure => Unit,
    ): (Vector[(String, Option[String])], Vector[Long], Vector[Map[List[String], Int]]) = {
      var outcome: (Vector[(String, Option[String])], Vector[Long], Vector[Map[List[String], Int]]) = null
      withRig { rig =>
        rig.action(new ControlledSender((_, onFailure) => onSend(onFailure))) ! rig.groupedUser
        rig.settle(1)
        outcome = (rig.responses.map(r => (r.requestName, r.message)), rig.intervals, rig.groupTimes)
      }
      outcome
    }

    val calledBack = reported(onFailure => onFailure(brokerFault))
    val thrown     = reported(_ => throw brokerFault)

    assertEquals(
      calledBack,
      (
        Vector("publish" -> Option("Failed to send request to Kafka broker: IllegalStateException: broker gone")),
        Vector(StepMillis),
        Vector(Map(Group -> StepMillis.toInt)),
      ),
    )
    assertEquals(thrown, calledBack)
  }

  test("an acknowledged publish is reported once as OK and counts towards its group") {
    withRig { rig =>
      rig.action(new ControlledSender((onSuccess, _) => onSuccess(metadata))) ! rig.groupedUser
      rig.settle(1)

      assertEquals(rig.responses.map(r => (r.requestName, r.status, r.message)), Vector(("publish", OK: Status, None)))
      assertEquals(rig.intervals, Vector(StepMillis))
      assertEquals(rig.next.sessions.map(_.isFailed), Vector(false))
      assertEquals(rig.groupTimes, Vector(Map(Group -> StepMillis.toInt)))
    }
  }

  test("a publish failed through the callback is reported once as KO and counts towards its group") {
    withRig { rig =>
      rig.action(new ControlledSender((_, onFailure) => onFailure(brokerFault))) ! rig.groupedUser
      rig.settle(1)

      assertEquals(
        rig.responses.map(r => (r.requestName, r.status, r.message)),
        Vector(
          ("publish", KO: Status, Some("Failed to send request to Kafka broker: IllegalStateException: broker gone")),
        ),
      )
      assertEquals(rig.intervals, Vector(StepMillis))
      assertEquals(rig.next.sessions.map(_.isFailed), Vector(true))
      assertEquals(rig.groupTimes, Vector(Map(Group -> StepMillis.toInt)))
    }
  }

  test("a fatal error thrown by send is not turned into an outcome") {
    withRig { rig =>
      val fatal   = new LinkageError("fatal")
      val action  = rig.action(new ControlledSender((_, _) => throw fatal))
      val escaped =
        try {
          action.sendKafkaMessage("publish", KafkaProtocolMessage(null, "body".getBytes, "topic", "topic"), rig.user(1L))
          None
        } catch { case error: LinkageError => Some(error) }

      assertEquals(escaped, Some(fatal))
      assertEquals(rig.responses, Vector.empty)
      assertEquals(rig.next.sessions, Vector.empty)
    }
  }

  test("a send that throws and calls back with a failure later is reported once") {
    withRig { rig =>
      @volatile var callBack: OnFailure = null
      rig.action(new ControlledSender((_, onFailure) => { callBack = onFailure; throw brokerFault })) ! rig.user(1L)
      rig.settle(1)
      callBack(new IllegalStateException("batch expired"))

      assertEquals(rig.next.sessions.map(_.isFailed), Vector(true), "the virtual user must be advanced once")
      assertEquals(rig.responses.map(_.status), Vector(KO: Status))
      assertEquals(
        rig.responses.flatMap(_.message),
        Vector("Failed to send request to Kafka broker: IllegalStateException: broker gone"),
      )
    }
  }

  test("a send that throws after its acknowledgement stays OK and is reported once") {
    withRig { rig =>
      rig.action(new ControlledSender((onSuccess, _) => { onSuccess(metadata); throw brokerFault })) ! rig.user(1L)
      rig.settle(1)

      assertEquals(rig.next.sessions.map(_.isFailed), Vector(false), "the virtual user must be advanced once")
      assertEquals(rig.responses.map(_.status), Vector(OK: Status))
      assertEquals(rig.statsEngine.crashes.get(), Vector.empty)
    }
  }
}
