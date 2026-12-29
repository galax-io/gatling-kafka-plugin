package org.galaxio.gatling.kafka.integration

import com.dimafeng.testcontainers.ConfluentKafkaContainer
import io.gatling.commons.stats.{KO, OK, Status}
import io.gatling.commons.validation._
import io.gatling.core.session.{GroupedSession, Session}
import io.netty.channel.DefaultEventLoop
import org.apache.kafka.clients.admin.{NewTopic, OffsetSpec}
import org.apache.kafka.clients.producer.{ProducerConfig, RecordMetadata}
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.config.TopicConfig
import org.apache.kafka.common.serialization.Serdes
import org.galaxio.gatling.kafka.actions.KafkaRequestAction
import org.galaxio.gatling.kafka.client.KafkaSender
import org.galaxio.gatling.kafka.protocol.KafkaProtocol.{KafkaKeyMatcher, KafkaMessageMatcher}
import org.galaxio.gatling.kafka.protocol.{KafkaComponents, KafkaProtocol}
import org.galaxio.gatling.kafka.request.KafkaProtocolMessage
import org.galaxio.gatling.kafka.request.builder.KafkaAttributes
import org.galaxio.gatling.kafka.{CapturingAction, CheckYielding, KafkaCheck}

import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicReference
import scala.annotation.nowarn
import scala.concurrent.duration.{DurationInt, FiniteDuration}
import scala.jdk.CollectionConverters._

/** What a request ends as when the broker, the producer or the scenario's own code fails it: one entry in the report, one step
  * forward for the virtual user, and an interval counted towards the enclosing groups only when it measured the system under
  * test.
  */
@nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
class RequestOutcomeSpec extends munit.FunSuite with LifecycleHarness {

  private val Group           = "orders-flow"
  private val UndeliveredWait = 3.seconds
  private val MaxMessageBytes = 1024

  private def sessionIn(groups: String*): Session =
    GroupedSession.in(groups, System.currentTimeMillis())

  /** Keeps a record for as long as `UndeliveredWait` and then reports that it could not be delivered.
    *
    * Topics are not created automatically here, so a record for a topic nobody created waits in `send` for its metadata.
    */
  private def impatient(bootstrap: String): Map[String, AnyRef] =
    producerSettings(bootstrap) + (ProducerConfig.MAX_BLOCK_MS_CONFIG -> UndeliveredWait.toMillis.toString)

  private def withSender[A](settings: Map[String, AnyRef])(body: KafkaSender => A): A = {
    val sender = KafkaSender(settings)
    try body(sender)
    finally sender.close()
  }

  /** Runs `body` with a topic that does not exist and a sender that gives up on it. */
  private def withUndeliverable(kafka: ConfluentKafkaContainer, name: String)(
      body: (Run, String, KafkaSender) => Unit,
  ): Unit =
    withRun(kafka, name)(run => withSender(impatient(run.bootstrap))(body(run, s"$name-missing", _)))

  private def awaitAdvanced(next: CapturingAction, within: FiniteDuration = 30.seconds): Unit =
    awaitUntil("the virtual user is advanced", within)(next.sessions.nonEmpty)

  private def intervals(run: Run, name: String): Vector[Long] =
    run.responses(name).map(response => response.endTimestamp - response.startTimestamp)

  private def groupTimes(next: CapturingAction): Vector[Map[List[String], Int]] =
    next.sessions.map(GroupedSession.cumulated)

  test("an undelivered request reports the wait it took and adds none of it to its group") {
    withContainers { kafka =>
      withUndeliverable(kafka, "undelivered") { (run, missing, sender) =>
        val next = new CapturingAction
        run.send(KafkaKeyMatcher, "lost", sessionIn(Group), next, requestTopic = missing, sender = sender)
        awaitAdvanced(next)

        assertEquals(run.responses("lost").map(_.requestName), Vector("lost [rejected: not delivered]"))
        assertEquals(run.responses("lost").map(_.status), Vector(KO: Status))
        assert(
          intervals(run, "lost").head >= UndeliveredWait.toMillis,
          s"the interval is not the wait: ${run.responses("lost")}",
        )
        assertEquals(next.sessions.map(_.isFailed), Vector(true))
        assertEquals(groupTimes(next), Vector(Map(List(Group) -> 0)))
      }
    }
  }

  test("an undelivered request adds nothing to any of the nested groups around it") {
    withContainers { kafka =>
      withUndeliverable(kafka, "undelivered-nested") { (run, missing, sender) =>
        val next = new CapturingAction
        run.send(KafkaKeyMatcher, "lost", sessionIn("outer", "inner"), next, requestTopic = missing, sender = sender)
        awaitAdvanced(next)

        assertEquals(groupTimes(next), Vector(Map(List("outer") -> 0, List("outer", "inner") -> 0)))
      }
    }
  }

  test("a group holding an answered and an undelivered request accumulates the answered one only") {
    withContainers { kafka =>
      withUndeliverable(kafka, "undelivered-mixed") { (run, missing, sender) =>
        val afterAnswered = new CapturingAction
        val afterLost     = new CapturingAction
        run.send(KafkaKeyMatcher, "answered", sessionIn(Group), afterAnswered)
        run.expectOk("answered")
        awaitAdvanced(afterAnswered)
        run.send(KafkaKeyMatcher, "lost", afterAnswered.sessions.head, afterLost, requestTopic = missing, sender = sender)
        awaitAdvanced(afterLost)

        assertEquals(groupTimes(afterLost), Vector(Map(List(Group) -> intervals(run, "answered").sum.toInt)))
      }
    }
  }

  /** Sends one grouped request, ends it with `finish` and requires that its interval is in the group's time. */
  private def expectCounted(kafka: ConfluentKafkaContainer, name: String, status: Status)(
      checks: List[KafkaCheck] = Nil,
      replyTimeout: FiniteDuration = 60.seconds,
  )(finish: Run => Unit): Unit =
    withRun(kafka, name) { run =>
      val next = new CapturingAction
      run.send(KafkaKeyMatcher, "counted", sessionIn(Group), next, checks, replyTimeout)
      awaitUntil("the request has its channel")(run.isHeld(KafkaKeyMatcher))
      Thread.sleep(50)
      finish(run)
      awaitAdvanced(next)

      assertEquals(run.responses("counted").map(r => (r.requestName, r.status)), Vector("counted" -> status))
      assert(intervals(run, "counted").head > 0L, run.responses("counted").toString)
      assertEquals(groupTimes(next), Vector(Map(List(Group) -> intervals(run, "counted").head.toInt)))
    }

  private val throwingCheck: KafkaCheck = new CheckYielding(throw new IllegalStateException("check blew up"))

  test("an answered request counts towards its group") {
    withContainers(expectCounted(_, "counted-reply", OK)()(_.answer("counted")))
  }

  test("a request whose check fails counts towards its group") {
    withContainers(expectCounted(_, "counted-check", KO)(checks = List(throwingCheck))(_.answer("counted")))
  }

  test("a request nobody answers counts towards its group") {
    withContainers(expectCounted(_, "counted-timeout", KO)(replyTimeout = 10.seconds)(_ => ()))
  }

  test("a request failed by the consumer counts towards its group") {
    withContainers { kafka =>
      expectCounted(kafka, "counted-consumer", KO)() { run =>
        run.clock.onRead = () => if (run.onConsumerThread) throw new IllegalStateException("cannot handle")
        produce(run.sender, run.replyTopic, "other", "other")
      }
    }
  }

  test("an undelivered request gives back its own hold on a shared channel and no other") {
    withContainers { kafka =>
      withUndeliverable(kafka, "shared-channel") { (run, missing, sender) =>
        val afterLost = new CapturingAction
        run.send(KafkaKeyMatcher, "kept")
        awaitUntil("the first request has its channel")(run.isHeld(KafkaKeyMatcher))
        val sending   = new Thread(
          () => run.send(KafkaKeyMatcher, "lost", next = afterLost, requestTopic = missing, sender = sender),
          "sending-lost",
        )
        sending.start()
        awaitUntil("both requests hold the channel")(run.references(KafkaKeyMatcher) == 2)

        awaitAdvanced(afterLost)
        awaitUntil("the undelivered request gives its hold back")(run.references(KafkaKeyMatcher) == 1)
        run.sweep()
        assert(run.isHeld(KafkaKeyMatcher), "the channel was closed under a request still in flight")

        run.expectOk("kept")
        run.awaitIdle(KafkaKeyMatcher)
        run.sweep()
        assert(!run.isHeld(KafkaKeyMatcher), "an idle channel must be closed")
      }
    }
  }

  /** Sends through `delegate` and holds back the failure it reports until `release` is called. */
  private final class LateFailures(delegate: KafkaSender) extends KafkaSender {
    private val held = new AtomicReference[Option[() => Unit]](None)

    override def send(message: KafkaProtocolMessage)(onSuccess: RecordMetadata => Unit, onFailure: Throwable => Unit): Unit =
      delegate.send(message)(onSuccess, error => held.set(Some(() => onFailure(error))))

    override def close(): Unit = delegate.close()

    def holdsFailure: Boolean = held.get().isDefined

    def release(): Unit = held.get().foreach(_())
  }

  /** Two steps share a reply channel and a correlation id. The first one's record is not delivered, and that is reported after
    * its request has ended as `ended` and while the second one's is in flight; the second one must still get its own reply.
    */
  private def expectLateFailureIgnored(kafka: ConfluentKafkaContainer, name: String, ended: String)(
      replyTimeout: FiniteDuration,
      endsBeforeSecond: Boolean,
  ): Unit =
    withUndeliverable(kafka, name) { (run, missing, impatientSender) =>
      val matcher = KafkaMessageMatcher(_ => "shared-id".getBytes)
      val sender  = new LateFailures(impatientSender)
      val next    = new CapturingAction
      run.send(matcher, "first", replyTimeout = replyTimeout, requestTopic = missing, sender = sender)
      awaitUntil("the producer gives up on the first record", 30.seconds)(sender.holdsFailure)
      if (endsBeforeSecond) awaitUntil("the first request ends", 30.seconds)(run.responses("first").nonEmpty)
      run.send(matcher, "second", next = next)
      awaitUntil("only the second request is in flight")(run.responses("first").nonEmpty && run.references(matcher) == 1)

      sender.release()
      run.expectOk("second")
      awaitAdvanced(next)

      assertEquals(run.responses("second").map(_.requestName), Vector("second"))
      assertEquals(next.sessions.map(_.isFailed), Vector(false))
      assertEquals(run.responses("first").size, 1)
      assert(run.responses("first").head.message.exists(_.startsWith(ended)), run.responses("first").toString)
      run.awaitIdle(matcher)
    }

  test("a delivery failure of a request that timed out does not end another step's request with the same id") {
    withContainers(
      expectLateFailureIgnored(_, "late-after-timeout", "Reply timeout after")(10.seconds, endsBeforeSecond = true),
    )
  }

  test("a delivery failure of a displaced request does not end the request of the step that displaced it") {
    withContainers(expectLateFailureIgnored(_, "late-after-reuse", "Match id reused")(60.seconds, endsBeforeSecond = false))
  }

  test("a request-reply handed to a closed producer ends once and gives its hold back once") {
    withContainers { kafka =>
      withRun(kafka, "closed-producer") { run =>
        val replyTimeout = 5.seconds
        val next         = new CapturingAction
        val closed       = KafkaSender(producerSettings(run.bootstrap))
        closed.close()
        run.send(KafkaKeyMatcher, "closed", sessionIn(Group), next, replyTimeout = replyTimeout, sender = closed)
        awaitAdvanced(next)
        run.awaitIdle(KafkaKeyMatcher)
        Thread.sleep((replyTimeout + 2.seconds).toMillis)

        assertEquals(run.responses("closed").map(_.requestName), Vector("closed [rejected: not delivered]"))
        assertEquals(next.sessions.map(_.isFailed), Vector(true))
        assertEquals(run.references(KafkaKeyMatcher), 0)
      }
    }
  }

  private def publishing(run: Run, sender: KafkaSender, next: CapturingAction): KafkaRequestAction[Array[Byte], Array[Byte]] =
    new KafkaRequestAction[Array[Byte], Array[Byte]](
      KafkaComponents(
        run.coreComponents,
        KafkaProtocol(producerSettings(run.bootstrap), Map.empty, 60.seconds, KafkaKeyMatcher),
        None,
        sender,
      ),
      KafkaAttributes[Array[Byte], Array[Byte]](
        requestName = _ => "publish".success,
        producerTopic = _ => run.requestTopic.success,
        consumerTopic = None,
        key = None,
        value = _ => "body".getBytes.success,
        headers = None,
        keySerde = None,
        valueSerde = Serdes.ByteArray(),
        checks = Nil,
      ),
      run.coreComponents,
      next,
      None,
    )

  /** Publishes `body` in a group to a topic that takes at most `MaxMessageBytes`, and requires that the interval until the
    * broker's answer is in the group's time.
    */
  private def expectPublishCounted(kafka: ConfluentKafkaContainer, name: String, body: Array[Byte], status: Status): Unit =
    withRun(kafka, name) { run =>
      val topic    = s"$name-limited"
      val limits   = Map(TopicConfig.MAX_MESSAGE_BYTES_CONFIG -> MaxMessageBytes.toString)
      withAdmin(run.bootstrap)(
        _.createTopics(List(new NewTopic(topic, 1, 1.toShort).configs(limits.asJava)).asJava).all().get(30, TimeUnit.SECONDS),
      )
      val linger   = 50L
      val settings = producerSettings(run.bootstrap) + (ProducerConfig.LINGER_MS_CONFIG -> linger.toString)
      withSender(settings) { sender =>
        val next = new CapturingAction
        publishing(run, sender, next)
          .sendKafkaMessage("publish", KafkaProtocolMessage("key".getBytes, body, topic, topic), sessionIn(Group))
        awaitAdvanced(next)

        assertEquals(run.responses("publish").map(r => (r.requestName, r.status)), Vector("publish" -> status))
        assert(intervals(run, "publish").head >= linger, run.responses("publish").toString)
        assertEquals(next.sessions.map(_.isFailed), Vector(status == KO))
        assertEquals(groupTimes(next), Vector(Map(List(Group) -> intervals(run, "publish").head.toInt)))
      }
    }

  test("a publish the broker acknowledges counts towards its group") {
    withContainers(expectPublishCounted(_, "publish-acknowledged", "body".getBytes, OK))
  }

  test("a publish the broker refuses counts towards its group") {
    withContainers(expectPublishCounted(_, "publish-refused", new Array[Byte](MaxMessageBytes * 4), KO))
  }

  test("a publish the producer refuses before send returns is reported once") {
    withContainers { kafka =>
      withRun(kafka, "too-large") { run =>
        val maxRequestSize = 1024
        val limited        = producerSettings(run.bootstrap) + (ProducerConfig.MAX_REQUEST_SIZE_CONFIG -> maxRequestSize.toString)
        withSender(limited) { sender =>
          val next = new CapturingAction
          publishing(run, sender, next).sendKafkaMessage(
            "publish",
            KafkaProtocolMessage(
              "key".getBytes,
              Array.fill(maxRequestSize * 4)('x'.toByte),
              run.requestTopic,
              run.requestTopic,
            ),
            sessionIn(Group),
          )

          assertEquals(run.responses("publish").map(_.status), Vector(KO: Status))
          assert(run.responses("publish").head.message.exists(_.contains("RecordTooLargeException: ")))
          assertEquals(next.sessions.map(_.isFailed), Vector(true))
        }
      }
    }
  }

  test("a publish whose send throws and whose callback fails later is reported once") {
    withContainers { kafka =>
      withRun(kafka, "thrown-and-called-back") { run =>
        val deliveryTimeout = 3.seconds
        val uninitialised   = producerSettings(run.bootstrap) ++ Map(
          ProducerConfig.TRANSACTIONAL_ID_CONFIG    -> uniqueGroup(),
          ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG  -> "1000",
          ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG -> deliveryTimeout.toMillis.toString,
        )
        val eventLoop       = new DefaultEventLoop
        try
          withSender(uninitialised) { sender =>
            val next = new CapturingAction
            publishing(run, sender, next) ! Session("scenario", 1L, eventLoop)
            awaitAdvanced(next)
            Thread.sleep((deliveryTimeout + 3.seconds).toMillis)

            assertEquals(next.sessions.map(_.isFailed), Vector(true), "the virtual user must be advanced once")
            assertEquals(run.responses("publish").map(_.status), Vector(KO: Status))
            assertEquals(run.statsEngine.crashes.get(), Vector.empty)
          }
        finally {
          eventLoop.shutdownGracefully(0L, 1L, TimeUnit.SECONDS)
          ()
        }
      }
    }
  }

  test("a request-reply whose matcher throws is rejected before it is sent or takes a channel") {
    withContainers { kafka =>
      withRun(kafka, "throwing-matcher") { run =>
        val matcher = KafkaMessageMatcher(_ => throw new IllegalStateException("boom"))
        val next    = new CapturingAction
        run.send(matcher, "unmatched", sessionIn(Group), next)

        assertEquals(run.responses("unmatched").map(_.requestName), Vector("unmatched [rejected: no correlation id]"))
        assertEquals(next.sessions.map(_.isFailed), Vector(true))
        assertEquals(groupTimes(next), Vector(Map(List(Group) -> 0)))
        assert(!run.isHeld(matcher), "a rejected request must not hold a channel")
        assertEquals(endOffset(run.bootstrap, run.requestTopic), 0L, "a rejected request must not be published")
      }
    }
  }

  private def endOffset(bootstrap: String, topic: String): Long =
    withAdmin(bootstrap) { admin =>
      val partition = new TopicPartition(topic, 0)
      admin
        .listOffsets(Map(partition -> OffsetSpec.latest()).asJava)
        .partitionResult(partition)
        .get(30, TimeUnit.SECONDS)
        .offset()
    }
}
