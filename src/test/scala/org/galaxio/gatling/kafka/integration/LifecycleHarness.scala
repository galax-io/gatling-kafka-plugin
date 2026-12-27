package org.galaxio.gatling.kafka.integration

import com.dimafeng.testcontainers.munit.TestContainerForAll
import com.dimafeng.testcontainers.{ConfluentKafkaContainer, ContainerDef}
import io.gatling.commons.stats.{OK, Status}
import io.gatling.commons.util.Clock
import io.gatling.commons.validation._
import io.gatling.core.CoreComponents
import io.gatling.core.action.Action
import io.gatling.core.actor.ActorSystem
import io.gatling.core.config.GatlingConfiguration
import io.gatling.core.session.Session
import io.gatling.core.stats.{LoggedResponse, RecordingStatsEngine}
import org.apache.kafka.clients.admin.{AdminClient, AdminClientConfig, NewTopic, OffsetSpec}
import org.apache.kafka.clients.consumer.{ConsumerConfig, KafkaConsumer}
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.errors.RetriableException
import org.apache.kafka.common.serialization.{ByteArrayDeserializer, ByteArraySerializer, Serdes}
import org.galaxio.gatling.kafka.KafkaCheck
import org.galaxio.gatling.kafka.actions.KafkaRequestReplyAction
import org.galaxio.gatling.kafka.client.{DynamicKafkaConsumer, KafkaMessageTrackerPool, KafkaSender}
import org.galaxio.gatling.kafka.protocol.KafkaProtocol.KafkaMatcher
import org.galaxio.gatling.kafka.protocol.{KafkaComponents, KafkaProtocol}
import org.galaxio.gatling.kafka.request.KafkaProtocolMessage
import org.galaxio.gatling.kafka.request.builder.KafkaAttributes
import org.testcontainers.utility.DockerImageName

import java.time.Duration
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.{
  AbstractExecutorService,
  ConcurrentLinkedQueue,
  CountDownLatch,
  ExecutionException,
  ExecutorService,
  Future,
  ScheduledFuture,
  TimeUnit,
}
import java.util.{AbstractQueue, UUID}
import scala.annotation.nowarn
import scala.concurrent.duration.{DurationInt, FiniteDuration}
import scala.jdk.CollectionConverters._
import scala.util.{Failure, Success, Try}

/** A point a thread stops at until the test lets it go. */
private[integration] final class Gate {
  private val arrived = new CountDownLatch(1)
  private val opened  = new CountDownLatch(1)

  def pass(): Unit = {
    arrived.countDown()
    if (!opened.await(1, TimeUnit.MINUTES)) throw new IllegalStateException("the test never opened this gate")
  }

  def awaitArrival(what: String): Unit =
    if (!arrived.await(30, TimeUnit.SECONDS)) throw new AssertionError(s"$what never reached its stopping point")

  def open(): Unit = opened.countDown()
}

/** The consumer's work queue with observation points, sharing its contents with the queue it replaces. */
private[integration] final class ObservedQueue[A](delegate: java.util.Queue[A]) extends AbstractQueue[A] {
  @volatile var beforeAdd: () => Unit = () => ()
  @volatile var onEmpty: () => Unit   = () => ()

  /** How often a thread has found nothing here. Grows on every turn of the consumer loop. */
  val emptySightings: AtomicLong = new AtomicLong(0L)
  val additions: AtomicLong      = new AtomicLong(0L)

  /** The thread that takes the work: the first one to look for it. */
  @volatile var reader: Thread = _

  private def sawNothing(): Unit = {
    if (reader == null) reader = Thread.currentThread()
    emptySightings.incrementAndGet()
    onEmpty()
  }

  override def offer(element: A): Boolean = {
    beforeAdd()
    additions.incrementAndGet()
    delegate.offer(element)
  }

  override def poll(): A = {
    val element = delegate.poll()
    if (element == null) sawNothing()
    element
  }

  override def isEmpty: Boolean = {
    val empty = delegate.isEmpty
    if (empty) sawNothing()
    empty
  }

  override def peek(): A                         = delegate.peek()
  override def iterator(): java.util.Iterator[A] = delegate.iterator()
  override def size(): Int                       = delegate.size()
}

/** Runs each task on `delegate` after the gate that was installed when the task was submitted. */
private[integration] final class GatedExecutor(delegate: ExecutorService) extends AbstractExecutorService {
  @volatile var gate: Option[Gate] = None

  override def execute(task: Runnable): Unit = {
    val installed = gate
    delegate.execute(() => { installed.foreach(_.pass()); task.run() })
  }

  override def shutdown(): Unit                                         = delegate.shutdown()
  override def shutdownNow(): java.util.List[Runnable]                  = delegate.shutdownNow()
  override def isShutdown: Boolean                                      = delegate.isShutdown
  override def isTerminated: Boolean                                    = delegate.isTerminated
  override def awaitTermination(timeout: Long, unit: TimeUnit): Boolean = delegate.awaitTermination(timeout, unit)
}

/** A wall clock that lets a test stop, or fail, whichever thread reads it. */
private[integration] final class InterceptedClock extends Clock {
  @volatile var onRead: () => Unit = () => ()

  override def nowMillis: Long = { onRead(); System.currentTimeMillis() }
}

@nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
private[integration] object Reflection {
  def read(owner: AnyRef, name: String): AnyRef = {
    val field = owner.getClass.getDeclaredField(name)
    field.setAccessible(true)
    field.get(owner)
  }

  def replace(owner: AnyRef, name: String, value: AnyRef): Unit = {
    val field = owner.getClass.getDeclaredField(name)
    field.setAccessible(true)
    field.set(owner, value)
  }

  /** The consumer's queues, found by type: how many there are is not part of what these suites pin. */
  def observeQueues(consumer: DynamicKafkaConsumer[_, _]): Vector[ObservedQueue[AnyRef]] =
    consumer.getClass.getDeclaredFields.toVector.filter(_.getType == classOf[java.util.Queue[_]]).map { field =>
      field.setAccessible(true)
      val observed = new ObservedQueue[AnyRef](field.get(consumer).asInstanceOf[java.util.Queue[AnyRef]])
      field.set(consumer, observed)
      observed
    }
}

/** A broker, topics and one request-reply run, with the races between its threads under the test's control.
  *
  * The stopping points are places both the pool and the consumer already pass through — their queues, their executor, their
  * clock — so nothing exists in the production code for the sake of these suites.
  */
@nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
private[integration] trait LifecycleHarness extends TestContainerForAll { self: munit.FunSuite =>

  override val containerDef: ContainerDef { type Container = ConfluentKafkaContainer } =
    new ContainerDef {
      override type Container = ConfluentKafkaContainer

      override def createContainer(): ConfluentKafkaContainer = {
        val container = ConfluentKafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.9.5"))
        container.container.withEnv("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false")
        container
      }
    }

  override def munitTimeout: scala.concurrent.duration.Duration = 3.minutes

  protected def producerSettings(bootstrap: String): Map[String, AnyRef] = Map(
    ProducerConfig.BOOTSTRAP_SERVERS_CONFIG      -> bootstrap,
    ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG   -> classOf[ByteArraySerializer].getName,
    ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG -> classOf[ByteArraySerializer].getName,
  )

  protected def consumerSettings(bootstrap: String, group: String): Map[String, AnyRef] = Map(
    ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG        -> bootstrap,
    ConsumerConfig.GROUP_ID_CONFIG                 -> group,
    ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG   -> classOf[ByteArrayDeserializer].getName,
    ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG -> classOf[ByteArrayDeserializer].getName,
    ConsumerConfig.AUTO_OFFSET_RESET_CONFIG        -> "earliest",
    ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG -> "false",
  )

  protected def uniqueGroup(): String = s"lifecycle-${UUID.randomUUID()}"

  protected def withAdmin[A](bootstrap: String)(body: AdminClient => A): A = {
    val admin = AdminClient.create(Map[String, AnyRef](AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG -> bootstrap).asJava)
    try body(admin)
    finally admin.close()
  }

  /** Creates the topics and returns once the leader of every partition answers.
    *
    * The broker confirms a creation before it leads the new partitions, and until then a client asking for their offsets is
    * refused and backs off. A test that measures a subscription would measure that as well.
    */
  protected def createTopics(bootstrap: String, partitions: Int, names: String*): Unit =
    withAdmin(bootstrap) { admin =>
      admin.createTopics(names.map(new NewTopic(_, partitions, 1.toShort)).asJava).all().get(30, TimeUnit.SECONDS)
      val created = for (name <- names; partition <- 0 until partitions) yield new TopicPartition(name, partition)
      awaitUntil(s"every partition of ${names.mkString(", ")} has a leader that answers", 30.seconds)(
        leadersAnswer(admin, created),
      )
    }

  /** Whether the leaders of all `partitions` answer. A refusal the broker calls temporary is a no, any other one is thrown. */
  private def leadersAnswer(admin: AdminClient, partitions: Seq[TopicPartition]): Boolean =
    Try(admin.listOffsets(partitions.map(_ -> OffsetSpec.latest()).toMap.asJava).all().get(30, TimeUnit.SECONDS)) match {
      case Success(_)                                                                                => true
      case Failure(refused: ExecutionException) if refused.getCause.isInstanceOf[RetriableException] => false
      case Failure(unexpected)                                                                       => throw unexpected
    }

  /** The topics the broker currently assigns to the members of `group`. */
  protected def assignedTopics(bootstrap: String, group: String): Set[String] =
    withAdmin(bootstrap) { admin =>
      admin
        .describeConsumerGroups(List(group).asJava)
        .describedGroups()
        .get(group)
        .get(30, TimeUnit.SECONDS)
        .members()
        .asScala
        .flatMap(_.assignment().topicPartitions().asScala.map(_.topic()))
        .toSet
    }

  protected def awaitUntil(what: => String, within: FiniteDuration = 8.seconds)(condition: => Boolean): Unit = {
    val deadline = System.nanoTime() + within.toNanos
    var met      = condition
    while (!met && System.nanoTime() < deadline) { Thread.sleep(10); met = condition }
    assert(met, s"not within $within: $what")
  }

  /** Every key and value on partition 0 of the topic, as published. */
  protected def published(bootstrap: String, topic: String): Vector[(Array[Byte], Array[Byte])] = {
    val consumer  = new KafkaConsumer[Array[Byte], Array[Byte]](consumerSettings(bootstrap, uniqueGroup()).asJava)
    val partition = new TopicPartition(topic, 0)
    try {
      consumer.assign(List(partition).asJava)
      consumer.seekToBeginning(List(partition).asJava)
      val end      = consumer.endOffsets(List(partition).asJava).get(partition).longValue()
      val deadline = System.nanoTime() + 30.seconds.toNanos
      val records  = Vector.newBuilder[(Array[Byte], Array[Byte])]
      while (consumer.position(partition) < end && System.nanoTime() < deadline)
        consumer.poll(Duration.ofMillis(200)).asScala.foreach(r => records += r.key() -> r.value())
      records.result()
    } finally consumer.close()
  }

  protected def produce(sender: KafkaSender, topic: String, key: String, value: String): Unit = {
    val done                       = new CountDownLatch(1)
    @volatile var error: Throwable = null
    sender.send(KafkaProtocolMessage(key.getBytes, value.getBytes, topic, topic))(
      _ => done.countDown(),
      e => { error = e; done.countDown() },
    )
    assert(done.await(30, TimeUnit.SECONDS), s"producing onto $topic never completed")
    assert(error == null, s"producing onto $topic failed: $error")
  }

  private object Next extends Action {
    override def name: String                    = "next"
    override def !(session: Session): Unit       = ()
    override def execute(session: Session): Unit = ()
  }

  /** One pool with its consumer, driven through the real request-reply action. */
  protected final class Run(val bootstrap: String, val requestTopic: String, val replyTopic: String) {
    val group: String                        = uniqueGroup()
    val clock: InterceptedClock              = new InterceptedClock
    val actorSystem: ActorSystem             = new ActorSystem()
    val statsEngine: RecordingStatsEngine    = new RecordingStatsEngine
    val sender: KafkaSender                  = KafkaSender(producerSettings(bootstrap))
    val pool: KafkaMessageTrackerPool        =
      new KafkaMessageTrackerPool(consumerSettings(bootstrap, group), actorSystem, statsEngine, clock)
    val consumer: DynamicKafkaConsumer[_, _] =
      Reflection.read(pool, "consumer").asInstanceOf[DynamicKafkaConsumer[_, _]]
    private val continuations: GatedExecutor =
      new GatedExecutor(Reflection.read(pool, "continuationExecutor").asInstanceOf[ExecutorService])

    // Every release is the test's own: no background sweep, and an idle channel is releasable at once.
    pool.idleGraceMillis = 0L
    Reflection.read(pool, "idleSweep").asInstanceOf[ScheduledFuture[_]].cancel(false)
    Reflection.replace(pool, "continuationExecutor", continuations)

    val queues: Vector[ObservedQueue[AnyRef]] = Reflection.observeQueues(consumer)

    val coreComponents: CoreComponents =
      new CoreComponents(actorSystem, null, null, None, statsEngine, clock, null, GatlingConfiguration.loadForTest())

    private def action(
        matcher: KafkaMatcher,
        name: String,
        next: Action,
        checks: List[KafkaCheck],
        replyTimeout: FiniteDuration,
        sender: KafkaSender,
    ): KafkaRequestReplyAction[Array[Byte], Array[Byte]] =
      new KafkaRequestReplyAction[Array[Byte], Array[Byte]](
        KafkaComponents(
          coreComponents,
          KafkaProtocol(producerSettings(bootstrap), consumerSettings(bootstrap, group), replyTimeout, matcher),
          Some(pool),
          sender,
        ),
        KafkaAttributes[Array[Byte], Array[Byte]](
          requestName = _ => name.success,
          producerTopic = _ => requestTopic.success,
          consumerTopic = None,
          key = None,
          value = _ => Array.emptyByteArray.success,
          headers = None,
          keySerde = None,
          valueSerde = Serdes.ByteArray(),
          checks = checks,
        ),
        coreComponents,
        next,
        None,
      )

    def send(
        matcher: KafkaMatcher,
        name: String,
        session: Session = Session("scenario", 1L, null),
        next: Action = Next,
        checks: List[KafkaCheck] = Nil,
        replyTimeout: FiniteDuration = 60.seconds,
        requestTopic: String = Run.this.requestTopic,
        sender: KafkaSender = Run.this.sender,
    ): Unit =
      action(matcher, name, next, checks, replyTimeout, sender).sendKafkaMessage(
        name,
        KafkaProtocolMessage(name.getBytes, "request".getBytes, requestTopic, replyTopic),
        session,
      )

    def responses(name: String): Vector[LoggedResponse] = statsEngine.responses.get().filter(_.requestName.startsWith(name))

    /** Answers the request until it is reported.
      *
      * Repeated because `send` returns before the reply channel exists; an answer nobody could receive proves nothing.
      */
    def answer(name: String, within: FiniteDuration = 8.seconds): Unit = {
      val deadline = System.nanoTime() + within.toNanos
      while (responses(name).isEmpty && System.nanoTime() < deadline) {
        produce(sender, replyTopic, name, "reply")
        val pause = System.nanoTime() + 200.millis.toNanos
        while (responses(name).isEmpty && System.nanoTime() < pause) Thread.sleep(10)
      }
      assert(responses(name).nonEmpty, s"'$name' was answered on $replyTopic for $within and never saw a reply")
    }

    /** Answers the request until it is reported, then requires that it succeeded. */
    def expectOk(name: String, within: FiniteDuration = 8.seconds): Unit = {
      answer(name, within)
      assertEquals(responses(name).map(_.status), Vector(OK: Status), s"unexpected outcome: ${responses(name)}")
    }

    def requestReply(matcher: KafkaMatcher, name: String): Unit = { send(matcher, name); expectOk(name) }

    def sweep(): Unit = {
      val method = classOf[KafkaMessageTrackerPool].getDeclaredMethod("sweepIdleTrackers")
      method.setAccessible(true)
      method.invoke(pool)
      ()
    }

    private def channels: java.util.Map[AnyRef, AnyRef] = {
      val topics = Reflection.read(pool, "trackers").asInstanceOf[java.util.Map[String, AnyRef]]
      topics.get(replyTopic) match {
        case null                     => java.util.Collections.emptyMap()
        case map: java.util.Map[_, _] => map.asInstanceOf[java.util.Map[AnyRef, AnyRef]]
        case entry                    => Reflection.read(entry, "channels").asInstanceOf[java.util.Map[AnyRef, AnyRef]]
      }
    }

    private def channel(matcher: KafkaMatcher): Option[AnyRef] =
      channels.asScala.collectFirst { case (key, entry) if Reflection.read(key, "matcher") eq matcher => entry }

    def isHeld(matcher: KafkaMatcher): Boolean = channel(matcher).isDefined

    /** Requests in flight on the channel. */
    def references(matcher: KafkaMatcher): Int =
      channel(matcher)
        .map(Reflection.read(_, "refCount").asInstanceOf[java.util.concurrent.atomic.AtomicInteger].get())
        .getOrElse(fail("the channel is not held"))

    def awaitIdle(matcher: KafkaMatcher): Unit =
      awaitUntil("the channel has nothing in flight")(references(matcher) == 0)

    /** Waits until the consumer has applied everything submitted so far. */
    def awaitSubscriptionApplied(): Unit = {
      awaitUntil("the consumer took every subscription change")(queues.forall(_.size() == 0))
      // Several sightings of an empty queue fit into one turn, so this many are certainly later turns.
      val settled = queues.map(q => q -> (q.emptySightings.get() + 4L))
      awaitUntil("the consumer finished the turn that took them") {
        settled.forall { case (queue, sightings) => queue.emptySightings.get() >= sightings }
      }
    }

    /** Stops the consumer's thread inside the handling of a record, outside any lock of the pool. */
    def holdConsumerInRecord(): Gate = {
      val gate = new Gate
      clock.onRead = () => if (onConsumerThread) gate.pass()
      produce(sender, replyTopic, "hold", "hold")
      gate.awaitArrival("the consumer")
      clock.onRead = () => ()
      gate
    }

    /** Holds the readiness continuations submitted from now until `submit` returns. */
    def holdContinuation(submit: => Unit): Gate = {
      val gate = new Gate
      continuations.gate = Some(gate)
      try {
        submit
        gate.awaitArrival("the readiness continuation")
      } finally continuations.gate = None
      gate
    }

    /** Whether the calling thread is the one that polls. */
    def onConsumerThread: Boolean = queues.exists(_.reader eq Thread.currentThread())

    def onContinuationThread: Boolean = Thread.currentThread().getName.startsWith("gatling-kafka-tracker-continuation")

    def consumerTask: Future[_] = Reflection.read(pool, "consumerFuture").asInstanceOf[Future[_]]

    def awaitUnsubscribed(): Unit =
      awaitUntil(s"$replyTopic leaves the assignment, which is ${assignedTopics(bootstrap, group)}") {
        !assignedTopics(bootstrap, group).contains(replyTopic)
      }

    def awaitSubscribed(): Unit =
      awaitUntil(s"$replyTopic is assigned, the assignment is ${assignedTopics(bootstrap, group)}") {
        assignedTopics(bootstrap, group).contains(replyTopic)
      }

    def close(): Unit = {
      sender.close()
      actorSystem.close()
    }
  }

  protected def withRun(kafka: ConfluentKafkaContainer, name: String)(body: Run => Unit): Unit = {
    val run = new Run(kafka.bootstrapServers, s"$name-request", s"$name-reply")
    try {
      createTopics(kafka.bootstrapServers, 1, run.requestTopic, run.replyTopic)
      body(run)
    } finally run.close()
  }

  protected final class Outcome {
    val ready: AtomicLong                          = new AtomicLong(0L)
    val failures: ConcurrentLinkedQueue[Throwable] = new ConcurrentLinkedQueue[Throwable]()

    def awaitFailure(within: FiniteDuration = 8.seconds): Throwable = {
      awaitUntil("the acquisition reports its failure", within)(!failures.isEmpty)
      failures.peek()
    }
  }
}
