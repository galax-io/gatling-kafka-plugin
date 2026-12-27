package org.galaxio.gatling.kafka.integration

import com.dimafeng.testcontainers.ConfluentKafkaContainer
import io.gatling.commons.stats.{KO, Status}
import org.apache.kafka.clients.consumer.{
  ConsumerConfig,
  ConsumerRebalanceListener,
  ConsumerRecord,
  ConsumerRecords,
  KafkaConsumer,
}
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.errors.TimeoutException
import org.galaxio.gatling.kafka.client.{DynamicKafkaConsumer, KafkaSender}
import org.galaxio.gatling.kafka.protocol.KafkaProtocol.KafkaKeyMatcher

import java.time.Duration
import java.util.Properties
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicLong, AtomicReference}
import java.util.concurrent.{
  CompletableFuture,
  ConcurrentHashMap,
  ConcurrentLinkedQueue,
  CyclicBarrier,
  ExecutionException,
  TimeUnit,
}
import scala.annotation.nowarn
import scala.concurrent.duration.DurationInt
import scala.jdk.CollectionConverters._

/** How the consumer behind every reply channel starts serving a topic, keeps serving it, and stops. */
@nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
class ConsumerLifecycleSpec extends munit.FunSuite with LifecycleHarness {

  private type Bytes = Array[Byte]

  /** A real consumer that notes how it is used and can be told to fail to resolve positions. */
  private final class WatchedConsumer(settings: Properties) extends KafkaConsumer[Bytes, Bytes](settings) {
    val pollTimeouts: ConcurrentLinkedQueue[Long]  = new ConcurrentLinkedQueue[Long]()
    val polls: AtomicLong                          = new AtomicLong(0L)
    val pollsWithRecords: AtomicLong               = new AtomicLong(0L)
    val largestBatch: AtomicInteger                = new AtomicInteger(0)
    val positionCalls: AtomicLong                  = new AtomicLong(0L)
    val failedPositions: AtomicLong                = new AtomicLong(0L)
    val positioned: java.util.Set[String]          = ConcurrentHashMap.newKeySet[String]()
    val everSubscribed: java.util.Set[String]      = ConcurrentHashMap.newKeySet[String]()
    val closed: AtomicBoolean                      = new AtomicBoolean(false)
    @volatile var beforePosition: Duration => Unit = _ => ()

    override def poll(timeout: Duration): ConsumerRecords[Bytes, Bytes] = {
      pollTimeouts.add(timeout.toMillis)
      val records = super.poll(timeout)
      polls.incrementAndGet()
      if (!records.isEmpty) pollsWithRecords.incrementAndGet()
      largestBatch.accumulateAndGet(records.count(), (a, b) => math.max(a, b))
      records
    }

    override def position(partition: TopicPartition, timeout: Duration): Long = {
      positionCalls.incrementAndGet()
      try beforePosition(timeout)
      catch { case e: TimeoutException => failedPositions.incrementAndGet(); throw e }
      val position = super.position(partition, timeout)
      positioned.add(partition.topic())
      position
    }

    override def subscribe(topics: java.util.Collection[String], listener: ConsumerRebalanceListener): Unit = {
      everSubscribed.addAll(topics)
      super.subscribe(topics, listener)
    }

    override def close(): Unit = { super.close(); closed.set(true) }
  }

  private final class Subject(
      bootstrap: String,
      topics: Set[String] = Set.empty,
      overrides: Map[String, AnyRef] = Map.empty,
      val group: String = uniqueGroup(),
  )(onRecord: ConsumerRecord[Bytes, Bytes] => Unit) {
    val failures: ConcurrentLinkedQueue[Exception] = new ConcurrentLinkedQueue[Exception]()
    @volatile var onFailure: Exception => Unit     = _ => ()

    private val settings = consumerSettings(bootstrap, group) ++ overrides

    val consumer: DynamicKafkaConsumer[Bytes, Bytes] =
      DynamicKafkaConsumer[Bytes, Bytes](settings, topics, onRecord, e => { failures.add(e); onFailure(e) })

    val watched: WatchedConsumer = {
      Reflection.read(consumer, "consumer").asInstanceOf[KafkaConsumer[Bytes, Bytes]].close()
      val properties  = new Properties()
      properties.putAll(settings.asJava)
      val replacement = new WatchedConsumer(properties)
      Reflection.replace(consumer, "consumer", replacement)
      replacement
    }

    val thread: Thread = new Thread(consumer, s"subject-$group")
    thread.setDaemon(true)

    def start(): Unit = thread.start()

    def subscribe(topic: String): Unit = { consumer.requestTopicSubscription(topic).get(30, TimeUnit.SECONDS); () }

    def awaitPolls(count: Long): Unit = {
      val target = watched.polls.get() + count
      awaitUntil(s"$count more polls")(watched.polls.get() >= target)
    }

    /** Waits until `count` polls in a row ask for no position.
      *
      * A rebalance that a change of the subscription caused can end several polls later, and it resolves positions once more.
      */
    def awaitPollsWithoutPositions(count: Long): Unit =
      awaitUntil(s"$count polls in a row ask for no position") {
        val asked = watched.positionCalls.get()
        awaitPolls(count)
        watched.positionCalls.get() == asked
      }

    def failureLatched: Boolean =
      Reflection.read(consumer, "consumerFailure").asInstanceOf[AtomicReference[Exception]].get() != null

    def close(): Unit = {
      watched.beforePosition = _ => ()
      consumer.close()
      if (thread.isAlive) thread.join(10000)
    }
  }

  private def withSubject(subject: Subject)(body: Subject => Unit): Unit =
    try body(subject)
    finally subject.close()

  private def withSender(kafka: ConfluentKafkaContainer)(body: KafkaSender => Unit): Unit = {
    val sender = KafkaSender(producerSettings(kafka.bootstrapServers))
    try body(sender)
    finally sender.close()
  }

  private def valueOf(record: ConsumerRecord[Bytes, Bytes]): String = new String(record.value())

  private def failureOf(readiness: CompletableFuture[Void], withinSeconds: Long = 5): Throwable =
    intercept[ExecutionException](readiness.get(withinSeconds, TimeUnit.SECONDS)).getCause

  private def positionsUnavailable: Duration => Unit = _ => throw new TimeoutException("positions are unavailable")

  /** Puts `values` on `topic` before the consumer starts, so one poll returns them together. */
  private def produceBatch(kafka: ConfluentKafkaContainer, topic: String, values: Seq[String]): Unit = {
    createTopics(kafka.bootstrapServers, 1, topic)
    withSender(kafka)(sender => values.foreach(value => produce(sender, topic, "k", value)))
  }

  // --- subscription changes ---------------------------------------------------------------------------

  test("a topic requested and given back before the consumer looked is not subscribed, and its request fails") {
    withContainers { kafka =>
      createTopics(kafka.bootstrapServers, 1, "given-back")
      withSubject(new Subject(kafka.bootstrapServers)(_ => ())) { subject =>
        val readiness = subject.consumer.requestTopicSubscription("given-back")
        subject.consumer.removeTopicSubscription("given-back")
        subject.start()

        assert(failureOf(readiness).getMessage.contains("removed before it was assigned"), "unexpected reason")
        assert(!subject.watched.everSubscribed.contains("given-back"), "the topic was subscribed although nobody wants it")
      }
    }
  }

  test("closing fails a request queued behind a removal") {
    withContainers { kafka =>
      withSubject(new Subject(kafka.bootstrapServers)(_ => ())) { subject =>
        subject.consumer.removeTopicSubscription("some-topic")
        val readiness = subject.consumer.requestTopicSubscription("queued-behind")
        subject.consumer.close()

        assert(failureOf(readiness).getMessage.contains("closed"), "unexpected reason")
      }
    }
  }

  // --- a record that cannot be handled ----------------------------------------------------------------

  test("no record after the one whose handling failed reaches the handler") {
    withContainers { kafka =>
      produceBatch(kafka, "failing-batch", (1 to 5).map(_.toString))
      val handled = new ConcurrentLinkedQueue[String]()
      withSubject(new Subject(kafka.bootstrapServers, Set("failing-batch"))(record => {
        handled.add(valueOf(record))
        if (valueOf(record) == "2") throw new IllegalStateException("cannot handle")
      })) { subject =>
        subject.start()
        awaitUntil("the failure is reported")(!subject.failures.isEmpty)
        withSender(kafka)(produce(_, "failing-batch", "k", "later"))
        subject.thread.join(3000)

        assertEquals(handled.asScala.toList, List("1", "2"))
        assert(subject.watched.largestBatch.get() > 2, "the records did not arrive in one batch: this proves nothing")
      }
    }
  }

  test("a handling failure is reported once and ends the consumer") {
    withContainers { kafka =>
      produceBatch(kafka, "failing-once", (1 to 5).map(_.toString))
      withSubject(
        new Subject(kafka.bootstrapServers, Set("failing-once"))(_ => throw new IllegalStateException("cannot handle")),
      ) { subject =>
        subject.start()
        awaitUntil("the failure is reported")(!subject.failures.isEmpty)
        subject.thread.join(5000)

        assert(!subject.thread.isAlive, "the consumer thread is still running 5 s after the failure")
        assertEquals(subject.failures.asScala.map(_.getMessage).toList, List("cannot handle"))
        assert(subject.watched.closed.get(), "the Kafka consumer was not closed")
      }
    }
  }

  test("a handling failure fails the requests in flight and every later one with its cause") {
    withContainers { kafka =>
      withRun(kafka, "failing-pool") { run =>
        run.send(KafkaKeyMatcher, "in-flight")
        awaitUntil("the request has its channel")(run.isHeld(KafkaKeyMatcher))
        run.clock.onRead = () => if (run.onConsumerThread) throw new IllegalStateException("cannot handle")
        produce(run.sender, run.replyTopic, "other", "other")

        awaitUntil("the request in flight is reported")(run.responses("in-flight").nonEmpty)
        run.clock.onRead = () => ()
        run.send(KafkaKeyMatcher, "later")
        awaitUntil("the later request is reported")(run.responses("later").nonEmpty)

        assertEquals(run.responses("in-flight").map(_.status), Vector(KO: Status))
        assertEquals(run.responses("later").map(_.status), Vector(KO: Status))
        assert(run.responses("in-flight").head.message.exists(_.contains("cannot handle")), run.responses("in-flight").toString)
        assert(run.responses("later").head.message.exists(_.nonEmpty), run.responses("later").toString)
        awaitUntil("the pool's consumer ends", 5.seconds)(run.consumerTask.isDone)
      }
    }
  }

  test("after a handling failure a run still ends cleanly and subscriptions are refused at once") {
    withContainers { kafka =>
      withRun(kafka, "failed-shutdown") { run =>
        run.send(KafkaKeyMatcher, "in-flight")
        awaitUntil("the request has its channel")(run.isHeld(KafkaKeyMatcher))
        run.clock.onRead = () => if (run.onConsumerThread) throw new IllegalStateException("cannot handle")
        produce(run.sender, run.replyTopic, "other", "other")
        awaitUntil("the request in flight is reported")(run.responses("in-flight").nonEmpty)
        run.clock.onRead = () => ()

        val refused = run.consumer.requestTopicSubscription("anything")
        assert(refused.isCompletedExceptionally, "a subscription was accepted by a consumer that has failed")
        assertEquals(failureOf(refused).getCause.getMessage, "cannot handle")

        val reported = run.statsEngine.responses.get()
        val closing  = new Thread(() => run.actorSystem.close(), "closing")
        closing.start()
        closing.join(10000)
        assert(!closing.isAlive, "ending the run hangs after the failure")
        assertEquals(run.statsEngine.responses.get(), reported, "ending the run reported something more")
      }
    }
  }

  test("closing from the handler still hands over the rest of the batch") {
    withContainers { kafka =>
      produceBatch(kafka, "closing-batch", (1 to 5).map(_.toString))
      val handled = new ConcurrentLinkedQueue[String]()
      val self    = new AtomicReference[Subject]()
      withSubject(new Subject(kafka.bootstrapServers, Set("closing-batch"))(record => {
        handled.add(valueOf(record))
        if (valueOf(record) == "2") self.get().consumer.close()
      })) { subject =>
        self.set(subject)
        subject.start()
        subject.thread.join(15000)

        assert(!subject.thread.isAlive, "the consumer did not stop")
        assertEquals(handled.asScala.toList, (1 to 5).map(_.toString).toList)
        assert(subject.failures.isEmpty, s"closing was reported as a failure: ${subject.failures}")
      }
    }
  }

  test("a subscription requested while the failure is being reported is refused with its cause") {
    withContainers { kafka =>
      produceBatch(kafka, "failing-report", Seq("1"))
      val requested = new AtomicReference[CompletableFuture[Void]]()
      val refused   = new AtomicBoolean(false)
      withSubject(
        new Subject(kafka.bootstrapServers, Set("failing-report"))(_ => throw new IllegalStateException("cannot handle")),
      ) { subject =>
        subject.onFailure = _ => {
          val readiness = subject.consumer.requestTopicSubscription("anything")
          refused.set(readiness.isCompletedExceptionally)
          requested.set(readiness)
        }
        subject.start()
        awaitUntil("the failure is reported")(requested.get() != null)

        assert(refused.get(), "the request was accepted although the consumer had failed")
        assertEquals(failureOf(requested.get()).getCause.getMessage, "cannot handle")
      }
    }
  }

  test("a handling failure ends the consumer even while positions cannot be resolved") {
    withContainers { kafka =>
      produceBatch(kafka, "failing-stalled", Seq("1"))
      val self = new AtomicReference[Subject]()
      withSubject(new Subject(kafka.bootstrapServers, Set("failing-stalled"))(_ => {
        self.get().watched.beforePosition = budget => {
          Thread.sleep(budget.toMillis)
          throw new TimeoutException("positions are unavailable")
        }
        throw new IllegalStateException("cannot handle")
      })) { subject =>
        self.set(subject)
        subject.start()
        awaitUntil("the failure is reported")(!subject.failures.isEmpty)
        subject.thread.join(5000)
        assert(!subject.thread.isAlive, "the consumer waits for positions nobody needs any more")
      }
    }
  }

  // --- a new topic beside a silent one ----------------------------------------------------------------

  test("new topics do not wait for the records of a silent one") {
    withContainers { kafka =>
      val topics   = (1 to 20).map(i => s"beside-silent-$i")
      createTopics(kafka.bootstrapServers, 1, "silent" +: topics: _*)
      val received = ConcurrentHashMap.newKeySet[String]()
      withSubject(
        new Subject(
          kafka.bootstrapServers,
          overrides = Map(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG -> "10"),
        )(record => { received.add(record.topic()); () }),
      ) { subject =>
        subject.start()
        subject.subscribe("silent")
        val waits = topics.map { topic =>
          val started = System.nanoTime()
          subject.subscribe(topic)
          (System.nanoTime() - started) / 1000000L
        }
        withSender(kafka) { sender =>
          produce(sender, "silent", "k", "v")
          produce(sender, topics.last, "k", "v")
        }
        awaitUntil(s"both topics deliver, received from $received") {
          received.contains("silent") && received.contains(topics.last)
        }

        assert(waits.forall(_ <= 500L), s"readiness took, in ms: ${waits.mkString(", ")}")
        assert(
          subject.watched.pollTimeouts.asScala.forall(_ <= 100L),
          s"poll timeouts: ${subject.watched.pollTimeouts.asScala.toSet}",
        )
        assert(subject.failures.isEmpty, s"unexpected failures: ${subject.failures}")
      }
    }
  }

  /** Sends numbered records to a subscribed topic while new topics keep being requested. */
  private def underContinuousRequests(kafka: ConfluentKafkaContainer, name: String)(
      check: (Subject, Vector[Int], Vector[Int]) => Unit,
  ): Unit = {
    val topics       = (1 to 20).map(i => s"$name-$i")
    createTopics(kafka.bootstrapServers, 1, s"$name-stream" +: topics: _*)
    val received     = new ConcurrentLinkedQueue[Int]()
    val unpositioned = new ConcurrentLinkedQueue[String]()
    withSubject(new Subject(kafka.bootstrapServers)(record => {
      if (record.topic() == s"$name-stream") received.add(valueOf(record).toInt)
      Thread.sleep(1)
    })) { subject =>
      subject.start()
      subject.subscribe(s"$name-stream")
      withSender(kafka) { sender =>
        val requesting = new AtomicBoolean(true)
        val sent       = new AtomicInteger(0)
        val producing  = new Thread(
          () => while (requesting.get()) { produce(sender, s"$name-stream", "k", sent.get().toString); sent.incrementAndGet() },
          "producing",
        )
        producing.start()
        try
          topics.map { topic =>
            val readiness = subject.consumer.requestTopicSubscription(topic)
            // Runs on the thread that completes the readiness, so it sees the consumer as it was then.
            val checked   =
              readiness.thenRun(() => if (!subject.watched.positioned.contains(topic)) { unpositioned.add(topic); () })
            Thread.sleep(50)
            checked
          }.foreach(_.get(30, TimeUnit.SECONDS))
        finally {
          requesting.set(false)
          producing.join(30000)
        }
        awaitUntil(s"all ${sent.get()} records arrive, ${received.size()} did")(received.size() >= sent.get())
        subject.awaitPolls(2)
        assert(unpositioned.isEmpty, s"reported ready before their position was known: $unpositioned")
        assert(subject.failures.isEmpty, s"unexpected failures: ${subject.failures}")
        check(subject, received.asScala.toVector, (0 until sent.get()).toVector)
      }
    }
  }

  test("requests that arrive while the consumer is busy cost no record and repeat none") {
    withContainers { kafka =>
      underContinuousRequests(kafka, "busy") { (_, received, sent) => assertEquals(received, sent) }
    }
  }

  test("a subscribed topic keeps delivering while new topics are requested without a pause") {
    withContainers { kafka =>
      createTopics(kafka.bootstrapServers, 1, "steady")
      val received = new AtomicInteger(0)
      withSubject(new Subject(kafka.bootstrapServers)(_ => { received.incrementAndGet(); () })) { subject =>
        subject.start()
        subject.subscribe("steady")
        // A broker that is not next door: without the delay a record can slip in between two rebalances by luck.
        subject.watched.beforePosition = _ => Thread.sleep(90)
        val requesting = new AtomicBoolean(true)
        // Topics that do not exist: each request changes the subscription and stays unanswered.
        val requester  = new Thread(
          () => {
            var i = 0
            while (requesting.get()) { subject.consumer.requestTopicSubscription(s"steady-extra-$i"); i += 1; Thread.sleep(5) }
          },
          "requesting",
        )
        requester.start()
        try
          withSender(kafka) { sender =>
            (1 to 15).foreach { i =>
              produce(sender, "steady", "k", i.toString)
              awaitUntil(s"record $i arrives while topics keep being requested")(received.get() >= i)
            }
          }
        finally {
          requesting.set(false)
          requester.join(5000)
        }
        assert(subject.failures.isEmpty, s"unexpected failures: ${subject.failures}")
      }
    }
  }

  test("a request racing the close of a running consumer fails as closed, and the consumer ends") {
    withContainers { kafka =>
      createTopics(kafka.bootstrapServers, 1, "closing")
      (1 to 5).foreach { _ =>
        withSubject(new Subject(kafka.bootstrapServers)(_ => ())) { subject =>
          subject.start()
          subject.subscribe("closing")
          val barrier    = new CyclicBarrier(2)
          val requested  = new AtomicReference[CompletableFuture[Void]]()
          val requesting = new Thread(
            () => { barrier.await(); requested.set(subject.consumer.requestTopicSubscription("never-created")) },
            "requesting",
          )
          requesting.start()
          barrier.await()
          subject.consumer.close()
          requesting.join(5000)

          assert(failureOf(requested.get()).getMessage.contains("closed"), "unexpected reason")
          subject.thread.join(10000)
          assert(!subject.thread.isAlive, "the consumer did not stop")
          assert(subject.failures.isEmpty, s"closing was reported as a failure: ${subject.failures}")
        }
      }
    }
  }

  // --- fetch positions --------------------------------------------------------------------------------

  test("ordinary turns do not ask for positions, with records or without") {
    withContainers { kafka =>
      createTopics(kafka.bootstrapServers, 1, "ordinary")
      withSubject(new Subject(kafka.bootstrapServers)(_ => ())) { subject =>
        subject.start()
        subject.subscribe("ordinary")
        subject.awaitPolls(1)
        val asked = subject.watched.positionCalls.get()

        subject.awaitPolls(3)
        withSender(kafka)(sender => (1 to 3).foreach(i => produce(sender, "ordinary", "k", i.toString)))
        awaitUntil("a turn carries records")(subject.watched.pollsWithRecords.get() > 0)
        subject.awaitPolls(2)

        assertEquals(subject.watched.positionCalls.get() - asked, 0L)
      }
    }
  }

  test("positions that could not be resolved are asked for again until they are, and not after that") {
    withContainers { kafka =>
      createTopics(kafka.bootstrapServers, 1, "retried")
      withSubject(new Subject(kafka.bootstrapServers, Set("retried"))(_ => ())) { subject =>
        subject.watched.beforePosition = positionsUnavailable
        subject.start()
        awaitUntil("the attempt is repeated although nobody waits")(subject.watched.failedPositions.get() >= 3)
        subject.watched.beforePosition = _ => ()
        awaitUntil("the positions are resolved")(subject.watched.positioned.contains("retried"))
        subject.awaitPolls(1)
        val asked = subject.watched.positionCalls.get()
        subject.awaitPolls(3)

        assertEquals(subject.watched.positionCalls.get() - asked, 0L, "asked again after success")
        assert(!subject.failureLatched, "the consumer gave up over unresolved positions")
      }
    }
  }

  /** Makes another member of the group take part of the assignment, and leaves nobody waiting. */
  private def withSecondMember(bootstrap: String, subject: Subject, topic: String)(body: => Unit): Unit =
    withSubject(new Subject(bootstrap, group = subject.group)(_ => ())) { second =>
      second.start()
      second.subscribe(topic)
      body
    }

  test("every change of the assignment has all its positions resolved anew, and readiness comes after that") {
    withContainers { kafka =>
      createTopics(kafka.bootstrapServers, 2, "changing-a", "changing-b")
      withSubject(new Subject(kafka.bootstrapServers)(_ => ())) { subject =>
        subject.start()
        subject.subscribe("changing-a")

        subject.awaitPolls(1)
        subject.watched.positioned.clear()
        val resolvedAtReadiness = new AtomicReference[Set[String]]()
        subject.consumer
          .requestTopicSubscription("changing-b")
          .thenRun(() => resolvedAtReadiness.set(subject.watched.positioned.asScala.toSet))
          .get(30, TimeUnit.SECONDS)
        assertEquals(resolvedAtReadiness.get(), Set("changing-a", "changing-b"), "known when readiness was reported")

        subject.awaitPolls(1)
        subject.watched.positioned.clear()
        subject.consumer.removeTopicSubscription("changing-b")
        awaitUntil("positions are resolved after a topic was given back")(subject.watched.positioned.contains("changing-a"))

        subject.awaitPolls(1)
        subject.watched.positioned.clear()
        withSecondMember(kafka.bootstrapServers, subject, "changing-a") {
          awaitUntil("positions are resolved after the rebalance")(subject.watched.positioned.contains("changing-a"))
        }
      }
    }
  }

  test("unresolved positions fail only the request that waits for them") {
    withContainers { kafka =>
      createTopics(kafka.bootstrapServers, 1, "unresolved", "resolved")
      withSubject(new Subject(kafka.bootstrapServers)(_ => ())) { subject =>
        subject.watched.beforePosition = positionsUnavailable
        subject.start()
        val waiting = subject.consumer.requestTopicSubscription("unresolved")
        assert(failureOf(waiting, 30).getMessage.contains("fetch position could not be resolved"), "unexpected reason")
        subject.watched.beforePosition = _ => ()

        subject.subscribe("resolved")
        assert(!subject.failureLatched, "the consumer gave up over unresolved positions")
        assert(subject.failures.isEmpty, s"unexpected failures: ${subject.failures}")
      }
    }
  }

  test("a request its owner gave up on no longer keeps the consumer asking for positions") {
    withContainers { kafka =>
      createTopics(kafka.bootstrapServers, 1, "assigned")
      withSubject(new Subject(kafka.bootstrapServers)(_ => ())) { subject =>
        subject.start()
        subject.subscribe("assigned")
        val waiting = subject.consumer.requestTopicSubscription("never-created")
        subject.awaitPolls(3)
        assert(!waiting.isDone, "a topic without partitions was reported")
        waiting.completeExceptionally(new RuntimeException("the owner timed out"))

        subject.awaitPollsWithoutPositions(3)
      }
    }
  }

  test("a second member joining the group has the positions of the new assignment resolved, though nobody waits") {
    withContainers { kafka =>
      createTopics(kafka.bootstrapServers, 2, "shared")
      withSubject(new Subject(kafka.bootstrapServers)(_ => ())) { subject =>
        subject.start()
        subject.subscribe("shared")
        subject.awaitPolls(1)
        subject.watched.positioned.clear()
        withSecondMember(kafka.bootstrapServers, subject, "shared") {
          awaitUntil("positions are resolved after the rebalance")(subject.watched.positioned.contains("shared"))
        }
      }
    }
  }
}
