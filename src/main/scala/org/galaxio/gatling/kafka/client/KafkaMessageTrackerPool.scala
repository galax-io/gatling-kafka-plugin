package org.galaxio.gatling.kafka.client

import io.gatling.commons.util.Clock
import io.gatling.core.actor.{ActorRef, ActorSystem}
import io.gatling.core.stats.StatsEngine
import io.gatling.core.util.NameGen
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.galaxio.gatling.kafka.KafkaLogging
import org.galaxio.gatling.kafka.actions.KafkaRequestFailureMessages
import org.galaxio.gatling.kafka.client.KafkaMessageTracker.MessageConsumed
import org.galaxio.gatling.kafka.protocol.KafkaProtocol.KafkaMatcher
import org.galaxio.gatling.kafka.request.{KafkaProtocolMessage, KafkaSerdesImplicits}

import java.util.concurrent.atomic.{AtomicInteger, AtomicLong, AtomicReference}
import java.util.concurrent.{
  CompletableFuture,
  ConcurrentHashMap,
  ExecutorService,
  Executors,
  ScheduledThreadPoolExecutor,
  ThreadFactory,
  TimeUnit,
}
import scala.concurrent.duration.FiniteDuration
import scala.util.control.NonFatal
import scala.util.{Failure, Success, Try}

@deprecated(
  "Internal transport layer; will be replaced in gatling-kafka-plugin 3.0.0 by ProducerDispatch and TopicIntake.",
  since = "2.3.0",
)
object KafkaMessageTrackerPool {

  def apply(
      consumerSettings: Map[String, AnyRef],
      actorSystem: ActorSystem,
      statsEngine: StatsEngine,
      clock: Clock,
  ): Option[KafkaMessageTrackerPool] =
    Option.when(consumerSettings.contains(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG))(
      new KafkaMessageTrackerPool(consumerSettings, actorSystem, statsEngine, clock),
    )

  /** How long simulation shutdown waits for queued acquisition continuations to report their outcome. */
  private[client] val setupDrainTimeoutMillis: Long = 5000L

  /** How often idle reply channels are checked for release. */
  private[client] val idleSweepIntervalMillis: Long = 1000L

  /** Default idle grace before a reply channel is released.
    *
    * Deliberately not derived from the protocol's reply timeout: that would make the grace shorter than a single channel
    * establishment whenever the timeout is short, so a scenario would churn exactly as issue #165 describes. This is a
    * think-time scale, not a request-latency scale — it needs to outlast the gaps a realistic profile puts between requests
    * (pacing, pauses, ramp) and nothing else.
    */
  private[kafka] val defaultIdleGraceMillis: Long = 30000L

  /** One counter shared by every pool in the JVM, so each instance's threads carry a name nothing else can produce.
    *
    * Sibling simulations, or sibling test suites sharing one JVM, can hold live pools at the same time. A thread name that does
    * not vary per instance cannot be attributed to one pool's lifetime — a check for "has this name's thread exited" after
    * closing pool A can observe pool B's thread instead, and read a leak that is not there.
    */
  private val instanceCounter = new AtomicLong(0)
}

@deprecated(
  "Internal transport layer; will be replaced in gatling-kafka-plugin 3.0.0 by ProducerDispatch and TopicIntake.",
  since = "2.3.0",
)
final class KafkaMessageTrackerPool(
    consumerSettings: Map[String, AnyRef],
    actorSystem: ActorSystem,
    statsEngine: StatsEngine,
    clock: Clock,
) extends KafkaLogging with NameGen with KafkaSerdesImplicits {

  /** How long a reply channel may sit with nothing in flight before it is released.
    *
    * Not a constructor parameter: adding one would change this class's primary constructor signature, which is a binary break
    * for anything compiled against the current release and would force a major version for what is a bug fix. Internal to the
    * plugin and writable only so integration tests can shorten it — production never assigns it.
    */
  @volatile private[kafka] var idleGraceMillis: Long =
    KafkaMessageTrackerPool.defaultIdleGraceMillis // scalafix:ok DisableSyntax.var

  /** A reply channel and its bookkeeping.
    *
    * `refCount` is the number of requests currently in flight on this `(consumerTopic, matcher)`. It is an accurate measure of
    * that, and an inaccurate predictor of future use — which is the distinction issue #165 turns on. Releasing the channel the
    * moment the count reaches zero reads "nothing in flight" as "never needed again"; in a sequential scenario that inference
    * is wrong after every single request, so the channel is destroyed milliseconds before it is needed again and every request
    * pays a fresh subscription and rebalance.
    *
    * So reaching zero no longer tears the channel down — it starts an idle clock. `idleSweep` releases a channel only once it
    * has had nothing in flight for `graceMillis`. A sequential scenario re-acquires long before that and keeps its channel; a
    * reply topic derived per virtual user goes idle and is reclaimed, which is what issue #78 requires.
    */
  private case class TrackerEntry(
      actor: ActorRef[KafkaMessageTracker.TrackerMessage],
      refCount: AtomicInteger,
      /** `clock.nowMillis` when `refCount` last reached zero. Only meaningful while `refCount <= 0`. */
      idleSince: AtomicLong,
  )

  // Uses reference equality so distinct matcher instances with the same identityHashCode
  // are never conflated (identityHashCode collisions only affect bucket distribution).
  private class MatcherRef(val matcher: KafkaMatcher) {
    override def hashCode(): Int           = System.identityHashCode(matcher)
    override def equals(obj: Any): Boolean = obj match {
      case other: MatcherRef => matcher eq other.matcher
      case _                 => false
    }
    override def toString: String          = s"${matcher.getClass.getSimpleName}@${System.identityHashCode(matcher)}"
  }

  /** Everything the pool knows about one reply topic. The topic is in use while it has a channel or a pending acquisition.
    *
    * `pending` and `tracked` are read and written only inside `trackers.compute` of the same topic, which is also where the
    * subscription is requested and given up: the two requests reach the consumer in the order the decisions were made.
    */
  private final class TopicEntry {
    val channels: ConcurrentHashMap[MatcherRef, TrackerEntry] = new ConcurrentHashMap[MatcherRef, TrackerEntry]()

    /** Acquisitions that requested the subscription and have neither registered a tracker nor failed. */
    var pending: Int = 0 // scalafix:ok DisableSyntax.var

    /** Whether the topic ever had a tracker. One that never had stays subscribed when its acquisitions fail. */
    var tracked: Boolean = false // scalafix:ok DisableSyntax.var
  }

  private val trackers        = new ConcurrentHashMap[String, TopicEntry]
  private val trackerName     = "kafkaTracker"
  private val consumerFailure = new AtomicReference[Exception](null)

  // Per-instance executor so shutdown of one pool doesn't affect other pools or subsequent simulations.
  private val consumerExecutor: ExecutorService = Executors.newSingleThreadExecutor()

  /** Distinguishes this pool's threads from any other pool's in the same JVM. See `instanceCounter`. */
  private val instanceId: Long = KafkaMessageTrackerPool.instanceCounter.incrementAndGet()

  private def daemonThreads(name: String): ThreadFactory =
    (runnable: Runnable) => {
      val thread = new Thread(runnable, s"$name-$instanceId")
      thread.setDaemon(true)
      thread
    }

  /** This pool's own setup-executor thread name, unique per instance.
    *
    * Exists for a test (or an operator reading a thread dump) to attribute a live thread to the pool that created it, rather
    * than to "some tracker pool, somewhere" — the ambiguity that made a shared name unusable as a lifetime check once more than
    * one pool could be live in a process at once.
    */
  private[kafka] def setupThreadName: String = s"gatling-kafka-tracker-setup-$instanceId"

  /** Owns only scheduled work: the per-acquisition timeouts and the idle sweep. Nothing that can block runs here.
    *
    * Single-threaded, so anything long-running on it delays everything else on it — and what it schedules are the deadlines
    * that bound exactly such waits. A continuation blocking here would stall the timeouts meant to fire on it.
    */
  private val setupExecutor: ScheduledThreadPoolExecutor = {
    val executor = new ScheduledThreadPoolExecutor(1, daemonThreads("gatling-kafka-tracker-setup"))
    executor.setRemoveOnCancelPolicy(true)
    executor
  }

  /** Runs the readiness continuations, which hand the record to the producer.
    *
    * `KafkaProducer.send` blocks up to `max.block.ms` resolving metadata or waiting for accumulator space. On the scheduler
    * above, one such block would stall every other virtual user's acquisition, the idle sweep, and the acquisition timeouts
    * themselves — so a request that should fail on schedule would report late, which is the tool distorting its own
    * measurement. Cached rather than fixed: the threads are short-lived and mostly blocked, and a bounded pool would only move
    * the head-of-line blocking rather than remove it.
    */
  private val continuationExecutor: ExecutorService =
    Executors.newCachedThreadPool(daemonThreads("gatling-kafka-tracker-continuation"))

  private val consumer: DynamicKafkaConsumer[Array[Byte], Array[Byte]] =
    DynamicKafkaConsumer(
      if (consumerSettings.contains(ConsumerConfig.GROUP_ID_CONFIG))
        consumerSettings
      else
        consumerSettings + (ConsumerConfig.GROUP_ID_CONFIG -> s"gatling-kafka-test-${java.util.UUID.randomUUID()}"),
      Set.empty,
      record => {
        val kafkaProtocolMessage = KafkaProtocolMessage.from(record, None)
        val receivedTimestamp    = clock.nowMillis
        // Lock-free read: a stale snapshot after concurrent removal is benign —
        // the tracker actor simply won't match any pending request.
        Option(trackers.get(record.topic())).foreach { topicEntry =>
          topicEntry.channels.values().forEach { entry =>
            entry.actor ! MessageConsumed(
              receivedTimestamp,
              kafkaProtocolMessage,
            )
          }
        }
      },
      exception => {
        logger.error(
          "Consumer failure detected, propagating to {} active tracker(s): {}",
          trackers.size(),
          exception.getMessage,
        )
        logger.debug("Consumer failure stacktrace", exception)
        if (consumerFailure.compareAndSet(null, exception)) {
          val cause   = KafkaRequestFailureMessages.failureCause(exception)
          val failure = KafkaMessageTracker.ConsumerFailure(cause)
          trackers
            .values()
            .forEach(_.channels.values().forEach { entry =>
              entry.actor ! failure
              // Then stop it. Nothing will ever release these entries — the pool is finished — so their
              // timeout scans would otherwise keep firing for the rest of the run against bookkeeping the
              // failure broadcast has just cleared. The mailbox is FIFO, so the failure above is processed
              // first and every pending request still gets its KO.
              entry.actor ! KafkaMessageTracker.Stop(s"Consumer failure: $cause")
            })
          trackers.clear()
        }
      },
    )

  // One sweep per pool, not a timer per tracker. Off both the producer callback and the consumer poll
  // thread, so a release never sits on a path that measures latency.
  private val idleSweep = setupExecutor.scheduleAtFixedRate(
    () =>
      try sweepIdleTrackers()
      catch { case NonFatal(e) => logger.error("Idle tracker sweep failed", e) },
    KafkaMessageTrackerPool.idleSweepIntervalMillis,
    KafkaMessageTrackerPool.idleSweepIntervalMillis,
    TimeUnit.MILLISECONDS,
  )

  private val consumerFuture = consumerExecutor.submit(consumer)
  actorSystem.registerOnTermination {
    // Anything still held at the end of the run is released here rather than left to the actor system's
    // scheduler shutting down underneath it. Runs before ActorSystem.close() shuts its executor, so the
    // messages are still dispatched.
    trackers.values().forEach(_.channels.values().forEach(_.actor ! KafkaMessageTracker.Stop("Simulation is shutting down")))
    trackers.clear()
    logger.debug("Closing consumer {}", consumer)
    consumer.close()
    try {
      consumerFuture.get()
    } catch {
      case e: Throwable =>
        logger.error(e.getMessage, e)
    }
    // Ordering is deliberate, not belt-and-braces: this runs well before `setupExecutor.shutdown()`
    // below, with a consumer-future wait and a continuation drain in between. Without the cancel the
    // periodic sweep keeps firing across that window, on trackers already told to stop.
    idleSweep.cancel(false)
    consumerExecutor.shutdown()
    // Closing the consumer above failed every pending readiness, and those continuations run on the
    // continuation executor: they still have to report that failure back to the waiting virtual users,
    // so they are drained rather than discarded.
    continuationExecutor.shutdown()
    if (!continuationExecutor.awaitTermination(KafkaMessageTrackerPool.setupDrainTimeoutMillis, TimeUnit.MILLISECONDS)) {
      logger.warn("Tracker continuation executor did not drain in time; forcing shutdown")
      continuationExecutor.shutdownNow()
    }
    // The scheduler holds only acquisition timeouts, which are scheduled up to a full reply timeout out
    // and are moot now, plus the cancelled sweep. Dropping delayed tasks stops them stalling termination
    // until the grace period below expires; at the JDK default of true they would be held instead.
    setupExecutor.setExecuteExistingDelayedTasksAfterShutdownPolicy(false)
    setupExecutor.shutdown()
    if (!setupExecutor.awaitTermination(KafkaMessageTrackerPool.setupDrainTimeoutMillis, TimeUnit.MILLISECONDS)) {
      logger.warn("Tracker setup executor did not drain in time; forcing shutdown")
      setupExecutor.shutdownNow()
    }
  }

  private def withProducerTopic(producerTopic: String): KafkaProtocolMessage => KafkaProtocolMessage =
    _.copy(producerTopic = producerTopic)

  private def consumerFailedException(failure: Exception): IllegalStateException =
    new IllegalStateException("Kafka consumer failed; tracker pool can no longer be used", failure)

  /** Obtains, creating it if needed, the tracker for `(consumerTopic, messageMatcher)` and hands it to `onReady`. Never blocks
    * the calling thread: when the reply topic has to be subscribed first, the wait for its assignment happens on the pool's
    * setup executor and `onReady` runs there once the assignment lands. Exactly one of `onReady` and `onFailure` is invoked,
    * once.
    *
    * The slow path needs both executors, so they are checked up front: once either is shut down a rejected continuation would
    * be absorbed by the CompletableFuture that schedules it and never surface, leaving the caller with no outcome at all.
    */
  def acquireTracker(
      producerTopic: String,
      consumerTopic: String,
      messageMatcher: KafkaMatcher,
      responseTransformer: Option[KafkaProtocolMessage => KafkaProtocolMessage],
      timeout: FiniteDuration,
  )(
      onReady: ActorRef[KafkaMessageTracker.TrackerMessage] => Unit,
      onFailure: Throwable => Unit,
  ): Unit = {
    Option(consumerFailure.get()) match {
      case Some(failure) => onFailure(consumerFailedException(failure))
      case None          =>
        val mRef = new MatcherRef(messageMatcher)
        retainTracker(consumerTopic, mRef) match {
          case Some(tracker)                                                       =>
            // The consumer can fail between the check above and this point, in which case the failure
            // broadcast has already flushed this tracker and cleared the map. Handing it over anyway would
            // leave the request to wait out its whole reply timeout instead of failing with the real cause
            // — the same guard the readiness continuation applies on the slow path.
            Option(consumerFailure.get()) match {
              case Some(late) => onFailure(consumerFailedException(late))
              case None       => deliverReady(consumerTopic, messageMatcher, onReady, onFailure, tracker)
            }
          case None if setupExecutor.isShutdown || continuationExecutor.isShutdown =>
            onFailure(
              new IllegalStateException(
                s"Tracker pool is shutting down; cannot start tracking topic '$consumerTopic'",
              ),
            )
          case None                                                                =>
            startTracker(producerTopic, consumerTopic, messageMatcher, responseTransformer, timeout, mRef)(onReady, onFailure)
        }
    }
  }

  /** Takes one more reference to a tracker that already exists.
    *
    * The outer `computeIfPresent` holds the bin lock while the channels are touched, so a concurrent sweep cannot remove the
    * topic's entry in between.
    */
  private def retainTracker(consumerTopic: String, mRef: MatcherRef): Option[ActorRef[KafkaMessageTracker.TrackerMessage]] = {
    var found = Option.empty[ActorRef[KafkaMessageTracker.TrackerMessage]] // scalafix:ok DisableSyntax.var
    trackers.computeIfPresent(
      consumerTopic,
      (_, topicEntry) => {
        topicEntry.channels.computeIfPresent(
          mRef,
          (_, entry) => {
            entry.refCount.incrementAndGet()
            found = Some(entry.actor)
            entry
          },
        )
        topicEntry
      },
    )
    found
  }

  /** The slow path of `acquireTracker`: requests the subscription and lets the readiness future carry the wait.
    *
    * The pool may be going down, and the setup executor rejects new work once it is shut down. That is reported through
    * `onFailure`, rather than left to escape into the producer's delivery callback, where it would be swallowed and leave the
    * virtual user with neither a success nor a failure.
    */
  private def startTracker(
      producerTopic: String,
      consumerTopic: String,
      messageMatcher: KafkaMatcher,
      responseTransformer: Option[KafkaProtocolMessage => KafkaProtocolMessage],
      timeout: FiniteDuration,
      mRef: MatcherRef,
  )(
      onReady: ActorRef[KafkaMessageTracker.TrackerMessage] => Unit,
      onFailure: Throwable => Unit,
  ): Unit = {
    logger.debug(
      "Creating new tracker for topic {} matcher {}, there are currently {} other topic entries",
      consumerTopic,
      mRef,
      trackers.size(),
    )

    Try(beginAcquisition(consumerTopic)) match {
      case Failure(e)         => onFailure(e)
      case Success(readiness) =>
        def fail(e: Throwable): Unit = {
          endFailedAcquisition(consumerTopic)
          onFailure(e)
        }

        def register(): Unit =
          // The consumer can have failed between the assignment landing and this continuation
          // running; registering now would hand back a tracker that already missed the failure
          // broadcast, and the caller would wait out its whole reply timeout instead.
          Option(consumerFailure.get()) match {
            case Some(late) => fail(consumerFailedException(late))
            case None       =>
              Try(registerTracker(producerTopic, consumerTopic, messageMatcher, responseTransformer, mRef)) match {
                case Success(tracker) => deliverReady(consumerTopic, messageMatcher, onReady, onFailure, tracker)
                case Failure(e)       => fail(e)
              }
          }

        try {
          val timeoutTask = setupExecutor.schedule(
            new Runnable {
              override def run(): Unit = {
                readiness.completeExceptionally(
                  new RuntimeException(s"Timed out waiting for consumer assignment to topic '$consumerTopic' after $timeout"),
                )
              }
            },
            timeout.toMillis,
            TimeUnit.MILLISECONDS,
          )

          readiness.whenCompleteAsync(
            (_: Void, error: Throwable) => {
              timeoutTask.cancel(false)
              // `error` arrives unwrapped: `readiness` is the plain CompletableFuture returned by
              // requestTopicSubscription, every completion path calls completeExceptionally with a raw
              // exception, and this callback is registered on that same future rather than a derived
              // stage. A CompletionException unwrap used to sit here and could never fire.
              Option(error) match {
                case Some(cause) => fail(cause)
                case None        => register()
              }
            },
            continuationExecutor,
          )
        } catch {
          case NonFatal(e) => fail(e)
        }
    }
  }

  /** Requests the topic's subscription and marks the topic as being acquired, until `registerTracker` or `endFailedAcquisition`
    * ends the acquisition. Requesting only queues work for the consumer, so nothing waits under the lock.
    */
  private def beginAcquisition(consumerTopic: String): CompletableFuture[Void] = {
    var readiness: CompletableFuture[Void] = null // scalafix:ok DisableSyntax.var
    trackers.compute(
      consumerTopic,
      (_, existing) => {
        val topicEntry = Option(existing).getOrElse(new TopicEntry)
        readiness = consumer.requestTopicSubscription(consumerTopic)
        topicEntry.pending += 1
        topicEntry
      },
    )
    readiness
  }

  /** Ends an acquisition that produced no tracker. A topic left without any use is given back by the next sweep, except one
    * that never had a tracker: it stays subscribed, so that a later attempt does not start its assignment over.
    */
  private def endFailedAcquisition(consumerTopic: String): Unit = {
    trackers.computeIfPresent(
      consumerTopic,
      (_, topicEntry) => {
        endAcquisition(topicEntry)
        if (topicEntry.pending == 0 && !topicEntry.tracked) null else topicEntry
      },
    )
    ()
  }

  /** Entries are dropped when the consumer fails or the run ends, so an acquisition can outlive the entry that counted it. */
  private def endAcquisition(topicEntry: TopicEntry): Unit =
    if (topicEntry.pending > 0) topicEntry.pending -= 1

  /** Hands the tracker over, keeping a failure in `onReady` from escaping into the caller — which may be the producer's I/O
    * callback, where it would be swallowed and leave the virtual user with no outcome at all.
    *
    * Such a failure is reported through `onFailure`. Handing over means telling the tracker actor, which enqueues the message
    * before dispatching it, so in principle a request could be reported as failed and still be processed later. In practice the
    * dispatch only rejects once the actor system's executor is shut down, which is terminal — the enqueued message can never
    * run — so reporting the failure is right, and staying silent would drop the virtual user from the report entirely.
    *
    * The channel's reference has one owner at a time. Until the handover succeeds it is the pool, which gives it back here;
    * after that it is the tracker, which gives it back when the request ends.
    */
  private def deliverReady(
      consumerTopic: String,
      messageMatcher: KafkaMatcher,
      onReady: ActorRef[KafkaMessageTracker.TrackerMessage] => Unit,
      onFailure: Throwable => Unit,
      tracker: ActorRef[KafkaMessageTracker.TrackerMessage],
  ): Unit =
    try onReady(tracker)
    catch {
      case NonFatal(e) =>
        logger.error("Tracker was acquired but handing it to the caller failed", e)
        releaseTracker(consumerTopic, messageMatcher)
        onFailure(e)
    }

  private def registerTracker(
      producerTopic: String,
      consumerTopic: String,
      messageMatcher: KafkaMatcher,
      responseTransformer: Option[KafkaProtocolMessage => KafkaProtocolMessage],
      mRef: MatcherRef,
  ): ActorRef[KafkaMessageTracker.TrackerMessage] = {
    val transformations =
      responseTransformer match {
        case Some(fn) => fn.compose(withProducerTopic(producerTopic))
        case None     => withProducerTopic(producerTopic)
      }

    // Atomic insert-or-increment under the outer bin lock so a concurrent
    // sweep cannot remove the outer entry between get-or-create and insert.
    var result: ActorRef[KafkaMessageTracker.TrackerMessage] = null // scalafix:ok DisableSyntax.var
    trackers.compute(
      consumerTopic,
      (_, existing) => {
        val topicEntry = Option(existing).getOrElse(new TopicEntry)
        topicEntry.channels.compute(
          mRef,
          (_, entry) => {
            Option(entry) match {
              case Some(existingEntry) =>
                existingEntry.refCount.incrementAndGet()
                result = existingEntry.actor
                existingEntry
              case None                =>
                // Started here rather than before the compute: acquisition no longer blocks, so N
                // concurrent first uses of a topic all reach this point, and every loser of the race
                // would otherwise leave behind a started actor that nothing ever stops — each one
                // still running its own periodic timeout scan. Creating the actor does not touch
                // `trackers`, so it is safe under the bin lock.
                val newActor = actorSystem.actorOf(
                  KafkaMessageTracker.actor(
                    genName(trackerName),
                    statsEngine,
                    clock,
                    messageMatcher,
                    Option(transformations),
                  ),
                )
                result = newActor
                TrackerEntry(newActor, new AtomicInteger(1), new AtomicLong(clock.nowMillis))
            }
          },
        )
        endAcquisition(topicEntry)
        topicEntry.tracked = true
        topicEntry
      },
    )
    result
  }

  /** Records that one request has finished with this channel.
    *
    * Reaching zero starts the idle clock; it does not release anything. See `TrackerEntry` for why the two are not the same
    * event. Releasing happens in `sweepIdleTrackers`, off the request path entirely.
    */
  def releaseTracker(consumerTopic: String, messageMatcher: KafkaMatcher): Unit = {
    val mRef = new MatcherRef(messageMatcher)
    trackers.computeIfPresent(
      consumerTopic,
      (_, topicEntry) => {
        topicEntry.channels.computeIfPresent(
          mRef,
          (_, entry) => {
            if (entry.refCount.decrementAndGet() <= 0) entry.idleSince.set(clock.nowMillis)
            entry
          },
        )
        topicEntry
      },
    )
  }

  /** Releases channels that have had nothing in flight for their grace period, and unsubscribes any reply topic left with no
    * channels and no acquisition in progress.
    *
    * Runs on the setup executor, so neither the producer's I/O callback thread nor the consumer's poll thread ever performs a
    * release. Every removal re-checks the entry's state inside `computeIfPresent`, so a request acquiring concurrently either
    * increments first (and the entry survives) or finds the entry already gone (and takes the slow path) — never both.
    */
  private[client] def sweepIdleTrackers(): Unit = {
    val now = clock.nowMillis
    trackers.forEach { (consumerTopic, topicEntry) =>
      val channels = topicEntry.channels
      channels.forEach { (mRef, entry) =>
        if (entry.refCount.get() <= 0 && now - entry.idleSince.get() >= idleGraceMillis) {
          var released = Option.empty[ActorRef[KafkaMessageTracker.TrackerMessage]] // scalafix:ok DisableSyntax.var
          channels.computeIfPresent(
            mRef,
            (_, current) =>
              if (current.refCount.get() <= 0 && now - current.idleSince.get() >= idleGraceMillis) {
                logger.debug("Releasing idle tracker for topic {} matcher {}", consumerTopic, mRef)
                released = Some(current.actor)
                null
              } else current,
          )
          // Outside the compute lambda: the bin lock is held inside it, and telling an actor is a side
          // effect on another object. Sent only once the entry
          // is gone, so no acquisition can be handed a tracker that is about to die. Dropping the entry
          // without this is the whole of issue #166 — the registration went, everything hanging off it
          // stayed.
          released.foreach(_ ! KafkaMessageTracker.Stop("Reply channel was released after going idle"))
        }
      }
      // The removal is requested under the topic's lock, where acquisitions request the subscription: it
      // can then never overtake, or be overtaken by, a request for a topic that is wanted again. It only
      // queues work for the consumer.
      if (channels.isEmpty)
        trackers.computeIfPresent(
          consumerTopic,
          (_, current) =>
            if (current.channels.isEmpty && current.pending == 0) {
              consumer.removeTopicSubscription(consumerTopic)
              null
            } else current,
        )
    }
  }
}
