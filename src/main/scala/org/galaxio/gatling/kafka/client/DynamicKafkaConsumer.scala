package org.galaxio.gatling.kafka.client

import com.typesafe.scalalogging.StrictLogging
import org.apache.kafka.clients.consumer.{ConsumerRebalanceListener, ConsumerRecord, ConsumerRecords, KafkaConsumer}
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.errors.WakeupException

import java.time.Duration
import java.util
import java.util.Properties
import java.util.concurrent.atomic.{AtomicBoolean, AtomicReference}
import java.util.concurrent.{CompletableFuture, ConcurrentHashMap, ConcurrentLinkedQueue, TimeUnit}
import scala.annotation.tailrec
// Justification: single-threaded consumer polling loop keeps local mutable subscription buffers for zero-churn updates.
import scala.collection.mutable // scalafix:ok DisableSyntax.mutableCollection
import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

@deprecated(
  "Internal transport layer; will be replaced in gatling-kafka-plugin 3.0.0 by ProducerDispatch and TopicIntake.",
  since = "2.3.0",
)
object DynamicKafkaConsumer {

  def apply[K, V](
      settingsMap: Map[String, AnyRef],
      topics: Set[String],
      onRecord: ConsumerRecord[K, V] => Unit,
      onFailure: Exception => Unit,
  ): DynamicKafkaConsumer[K, V] = {
    val settings = new Properties()
    settings.putAll(settingsMap.asJava)
    new DynamicKafkaConsumer[K, V](settings, topics, onRecord, onFailure)
  }

  /** One change of the subscription. Changes are applied in the order they were submitted. */
  private sealed trait SubscriptionChange
  private final case class Subscribe(topic: String, readiness: CompletableFuture[Void]) extends SubscriptionChange
  private final case class Unsubscribe(topic: String)                                   extends SubscriptionChange

  /** How long one `poll` may wait for records, and so how long a new subscription request can wait behind a silent topic before
    * the consumer looks at it. Records end the wait at once, so this does not delay a reply.
    */
  private val pollTimeout: Duration = Duration.ofMillis(100L)

  /** How long a changed subscription may wait for its assignment before the next change is applied regardless. A bound, not an
    * expectation: a rebalance normally ends the wait much sooner.
    */
  private val assignmentWaitMillis: Long = 1000L

  /** Backstop for an idle turn, in case a signal is ever missed.
    *
    * It bounds only the turns of a consumer that is subscribed to nothing. `requestTopicSubscription`,
    * `removeTopicSubscription` and `close` all wake such a turn directly, so the first topic is picked up at once and shutdown
    * is not delayed. Kept long rather than short precisely because nothing depends on it — an idle consumer should cost
    * nothing.
    */
  private val idleBackoffMillis: Long = 1000L

  /** Total budget for resolving fetch positions in one pass, across **all** assigned partitions.
    *
    * Bounded because the pass runs on the single thread that timestamps every reply for every topic on this consumer, and it
    * can run inside `poll()` via the rebalance listener: an unbounded wait there stalls the whole run, and a per-partition
    * budget would multiply by the assignment width and blow `max.poll.interval.ms` on a wide topic.
    */
  private val positionTimeoutMillis: Long = 10000L

  private[client] val consumerFailedMessage = "Kafka consumer failed; dynamic consumer can no longer be used"
  private[client] val consumerClosedMessage = "Kafka consumer is closed; topic subscription will not complete"
}

@deprecated(
  "Internal transport layer; will be replaced in gatling-kafka-plugin 3.0.0 by ProducerDispatch and TopicIntake.",
  since = "2.3.0",
)
final class DynamicKafkaConsumer[K, V] private (
    settings: Properties,
    topics: Set[String],
    onRecord: ConsumerRecord[K, V] => Unit,
    onFailure: Exception => Unit,
) extends Runnable with AutoCloseable with StrictLogging {
  import DynamicKafkaConsumer.{SubscriptionChange, Subscribe, Unsubscribe}

  private val topicsQueue: java.util.Queue[SubscriptionChange] = new ConcurrentLinkedQueue[SubscriptionChange]()
  topicsQueue.addAll(topics.map(Subscribe(_, CompletableFuture.completedFuture[Void](null))).asJava)

  /** Readiness waiting for its topic to show up in the assignment.
    *
    * Deliberately kept on the consumer rather than captured by the rebalance listener: a later `subscribe` replaces the
    * listener, and anything the previous one was holding would never be signalled.
    */
  private val awaitingAssignment: ConcurrentHashMap[String, java.util.Queue[CompletableFuture[Void]]] =
    new ConcurrentHashMap[String, java.util.Queue[CompletableFuture[Void]]]()

  /** Whether the consumer currently holds a subscription, tracked here rather than read back off the consumer.
    *
    * Only ever `subscribe` is called — never `assign` — so this is exactly the condition under which `poll` would throw.
    */
  @volatile private var subscribedToAnything: Boolean = false // scalafix:ok DisableSyntax.var

  /** Whether `position` has succeeded for every partition since the assignment last changed. Used by the consumer thread only.
    */
  private var positionsResolved: Boolean = false // scalafix:ok DisableSyntax.var

  /** Until when (`System.nanoTime`) further subscription changes wait their turn. Used by the consumer thread only.
    *
    * Each change makes the group rebalance, and a rebalance discards the fetches in progress. Changes applied one after another
    * would therefore keep every subscribed topic from ever delivering, for as long as new topics keep being requested. So a
    * change waits for the assignment of the previous one, and then leaves that assignment one poll's time to receive on.
    */
  private var changesHeldUntil: Long = System.nanoTime() // scalafix:ok DisableSyntax.var

  private def holdChanges(millis: Long): Unit =
    changesHeldUntil = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(millis)

  private def heldNanos: Long = math.max(0L, changesHeldUntil - System.nanoTime())

  /** Ends together with the hold on subscription changes, so that a waiting request is not kept for another poll. */
  private def nextPollTimeout: Duration = {
    val held = Duration.ofNanos(heldNanos)
    if (held.isZero || held.compareTo(DynamicKafkaConsumer.pollTimeout) > 0) DynamicKafkaConsumer.pollTimeout else held
  }

  /** Signalled when there is work to do or the consumer is closing, so an idle turn does not have to wait out a fixed backoff.
    */
  private val idleSignal = new Object

  private val running: AtomicBoolean                      = new AtomicBoolean(true)
  private val consumer: KafkaConsumer[K, V]               = new KafkaConsumer[K, V](settings)
  private val consumerFailure: AtomicReference[Exception] = new AtomicReference[Exception](null)

  def removeTopicSubscription(topic: String): Unit = {
    topicsQueue.add(Unsubscribe(topic))
    signalWork()
  }

  /** Requests that `topic` joins the subscription. Returns immediately; the future completes once the consumer holds an
    * assignment covering the topic, and fails if the consumer failed or was closed before that happened. The future carries no
    * deadline of its own — callers own their timeout policy.
    */
  def requestTopicSubscription(topic: String): CompletableFuture[Void] = {
    val readiness = new CompletableFuture[Void]()
    // Rejected here rather than allowed through to `subscribe`, which throws
    // "Topic collection to subscribe to cannot contain null or empty topic" on the consumer thread —
    // where the catch-all turns it into a permanent consumer failure and kills request-reply for every
    // scenario sharing this consumer. One virtual user whose reply-topic expression resolves to blank
    // should fail that user, not the run.
    if (Option(topic).forall(_.trim.isEmpty)) {
      readiness.completeExceptionally(
        new IllegalArgumentException("Reply topic is null or blank; check the replyTopic expression for this request"),
      )
    } else
      subscriptionUnavailable match {
        case Some(cause) => readiness.completeExceptionally(cause)
        case None        =>
          this.topicsQueue.add(Subscribe(topic, readiness))
          signalWork()
          // A failure or close racing with the enqueue above would have drained the queue before this
          // entry landed in it, leaving the future pending forever; resolve it here instead.
          subscriptionUnavailable.foreach(readiness.completeExceptionally)
      }
    readiness
  }

  private def subscriptionUnavailable: Option[Throwable] =
    Option(consumerFailure.get())
      .map(new IllegalStateException(DynamicKafkaConsumer.consumerFailedMessage, _))
      .orElse(Option.when(!running.get)(new IllegalStateException(DynamicKafkaConsumer.consumerClosedMessage)))

  /** Takes the changes submitted so far, in order. `close` and the consumer thread may both be here: each change goes to one of
    * them.
    */
  @tailrec
  private def drainChanges(take: SubscriptionChange => Unit): Unit =
    Option(topicsQueue.poll()) match {
      case Some(change) =>
        take(change)
        drainChanges(take)
      case None         => ()
    }

  private def failPendingSubscriptions(cause: Throwable): Unit = {
    drainChanges {
      case Subscribe(_, readiness) => readiness.completeExceptionally(cause)
      case Unsubscribe(_)          =>
    }
    awaitingAssignment.values().forEach(_.forEach(_.completeExceptionally(cause)))
    awaitingAssignment.clear()
  }

  /** Resolves the fetch position for **every** assigned partition, then completes readiness for the topics awaiting it.
    *
    * Assignment alone is not enough. It precedes fetch-position resolution, and the plugin defaults `auto.offset.reset` to
    * `latest`, so a reply produced between the two is skipped: the position resolves to the log end *after* that record, the
    * request never sees its answer, and it fails on the reply timeout — indistinguishable from a system under test that never
    * replied (issue #193).
    *
    * Positions are resolved for the whole assignment rather than only for awaited topics, because readiness is not a one-shot
    * property. The plugin calls `subscribe` on every reply-topic acquisition and every idle removal, and the default eager
    * assignor revokes and re-assigns *all* partitions each time — so a topic that completed readiness earlier gets fresh,
    * unpositioned partitions and would silently reopen the same window. Scoping this to `awaitingAssignment` made the fix hold
    * only until the second acquisition of a run, and leaned entirely on `enable.auto.commit` defaulting to true to restore the
    * position from the pre-revoke commit.
    *
    * Once resolved, positions hold until the assignment changes, so an ordinary turn does nothing here. A pass that failed is
    * repeated on the next turn, whether or not a topic is waiting.
    */
  private def completeAssignedReadiness(): Unit = {
    dropSettledReadiness()
    if (!positionsResolved || !awaitingAssignment.isEmpty) {
      val assigned = consumer.assignment()
      if (!assigned.isEmpty) {
        val failure = resolvePositions(assigned)
        positionsResolved = failure.isEmpty
        if (!awaitingAssignment.isEmpty) {
          assigned.asScala.map(_.topic()).toSet.foreach { (topic: String) =>
            Option(awaitingAssignment.remove(topic)).foreach { pending =>
              failure match {
                case None        => pending.forEach(_.complete(null))
                case Some(cause) => pending.forEach(_.completeExceptionally(cause))
              }
            }
          }
        }
      }
    }
  }

  /** Forgets readiness that is already settled — by its owner's timeout, for one — so that a topic that never gets a partition
    * does not count as awaited for the rest of the run. Only the consumer thread adds here, so a queue found empty stays empty.
    */
  private def dropSettledReadiness(): Unit = {
    awaitingAssignment.values().forEach { pending => pending.removeIf(_.isDone); () }
    awaitingAssignment.values().removeIf(_.isEmpty)
    ()
  }

  /** Resolves the fetch position for the whole assignment under **one** deadline, returning the failure rather than throwing.
    *
    * One budget for the pass, not one per partition. `position` takes a per-call timeout, so looping it handed each partition a
    * fresh 10 s and made the real bound `10 s × partitions` on the single thread that timestamps every reply for every topic —
    * long enough on a wide topic to blow `max.poll.interval.ms` and get the consumer evicted, which is the opposite of what the
    * bound was for. In practice the first call resolves every partition that needs it, so the rest are cache hits.
    *
    * Failure is scoped to the awaiting topics on purpose. Routing it through `markConsumerFailed` would latch `consumerFailure`
    * and refuse every present and future subscription for the rest of the run — the terminal state issue #143 exists to prevent
    * — over what may be one slow `ListOffsets`.
    *
    * `WakeupException` propagates: it is how `close()` interrupts a blocked call, and swallowing it would break shutdown.
    * `InterruptException` deliberately does **not** propagate. It is a `KafkaException`, not a
    * `java.lang.InterruptedException`, so the run loop's interrupt arm never matches it and it would reach the catch-all that
    * latches a permanent consumer failure — again #143, reached by the one exception a rethrow was meant to protect. Treated as
    * a position failure instead; `running` still governs shutdown.
    */
  private def resolvePositions(partitions: util.Collection[TopicPartition]): Option[Throwable] =
    try {
      val deadline = System.currentTimeMillis() + DynamicKafkaConsumer.positionTimeoutMillis
      partitions.forEach { tp =>
        val remaining = math.max(1L, deadline - System.currentTimeMillis())
        consumer.position(tp, Duration.ofMillis(remaining))
      }
      None
    } catch {
      case e: WakeupException =>
        throw e
      case NonFatal(e)        =>
        logger.error(s"Could not resolve a fetch position for $partitions; failing readiness for those topics only", e)
        Some(
          new IllegalStateException(
            s"Reply channel is subscribed to $partitions but its fetch position could not be resolved, " +
              "so a reply published now could be skipped; failing this topic rather than reporting it ready",
            e,
          ),
        )
    }

  private def markConsumerFailed(exception: Exception): Unit = {
    if (consumerFailure.compareAndSet(null, exception)) {
      failPendingSubscriptions(new IllegalStateException(DynamicKafkaConsumer.consumerFailedMessage, exception))
    }
  }

  /** Applies the pending subscription changes, in the order they were submitted, with a single `subscribe` call. */
  private def updateSubscription(): Unit = {
    if (!topicsQueue.isEmpty && heldNanos == 0) applySubscriptionChanges()
    completeAssignedReadiness()
  }

  private def applySubscriptionChanges(): Unit = {
    val currentSubscription = consumer.subscription().asScala.toSet
    val wanted              = mutable.Set.from(currentSubscription)
    val removed             = mutable.Set.empty[String]
    drainChanges {
      case Subscribe(topic, readiness) =>
        wanted.add(topic)
        awaitingAssignment
          .computeIfAbsent(topic, _ => new ConcurrentLinkedQueue[CompletableFuture[Void]]())
          .add(readiness)
        // A close() racing the two calls above can drain the map in between, leaving this entry
        // attached to a queue nothing holds any more; resolve it here instead of parking forever.
        subscriptionUnavailable.foreach(readiness.completeExceptionally)
      case Unsubscribe(topic)          =>
        wanted.remove(topic)
        removed.add(topic)
    }
    val allTopics           = wanted.toSet

    // Anything dropped from the subscription can never be assigned, so readiness still parked for it
    // would otherwise wait out the caller's full timeout on a topic nobody is listening to.
    removed.filterNot(allTopics.contains).foreach { topic =>
      Option(awaitingAssignment.remove(topic)).foreach { abandoned =>
        abandoned.forEach(
          _.completeExceptionally(
            new IllegalStateException(s"Subscription to topic '$topic' was removed before it was assigned"),
          ),
        )
      }
    }

    // Emptying the subscription is allowed: `subscribe` with an empty collection is defined as
    // `unsubscribe`, and the poll guard in `run` covers what follows.

    // Kafka ignores a subscribe() whose topic set is unchanged, so only call it on a real change.
    // Readiness does not depend on the resulting rebalance: it is resolved from the assignment below.
    if (allTopics != currentSubscription) {
      consumer.subscribe(
        allTopics.asJava,
        new ConsumerRebalanceListener {
          override def onPartitionsRevoked(partitions: util.Collection[TopicPartition]): Unit =
            logger.debug(s"revoked partitions $partitions")

          override def onPartitionsAssigned(partitions: util.Collection[TopicPartition]): Unit = {
            logger.debug(s"assigned partitions $partitions")
            positionsResolved = false
            completeAssignedReadiness()
            holdChanges(DynamicKafkaConsumer.pollTimeout.toMillis)
          }
        },
      )
      subscribedToAnything = allTopics.nonEmpty
      // With nothing subscribed there is no assignment to wait for, and the next topic is taken at once.
      holdChanges(if (subscribedToAnything) DynamicKafkaConsumer.assignmentWaitMillis else 0L)
      positionsResolved = false
    }
  }

  /** Waits until there is something to subscribe to, the consumer is closing, or the backoff elapses.
    *
    * The backoff is only a backstop against a missed signal; `requestTopicSubscription` and `close` both wake this directly.
    */
  private def awaitWork(): Unit =
    idleSignal.synchronized {
      if (running.get && topicsQueue.isEmpty) {
        idleSignal.wait(DynamicKafkaConsumer.idleBackoffMillis)
      }
    }

  private def signalWork(): Unit =
    idleSignal.synchronized(idleSignal.notifyAll())

  /** Hands the batch over record by record. A record that cannot be handled ends the consumer: the failure is latched before it
    * is reported, so a subscription requested meanwhile is refused with its cause, and nothing after that record is handed
    * over. Closing is different: the batch in progress is still handed over in full.
    */
  private def handleRecords(records: ConsumerRecords[K, V]): Unit = {
    records.iterator().asScala.takeWhile(_ => Option(consumerFailure.get()).isEmpty).foreach { record =>
      try this.onRecord(record)
      catch {
        case e: Exception =>
          markConsumerFailed(e)
          running.set(false)
          this.onFailure(e)
      }
    }
  }

  override def run(): Unit = {
    try {
      updateSubscription()
      while (running.get) { // scalafix:ok DisableSyntax.while
        // A consumer holding nothing to receive on throws on poll, and that exception reaches
        // markConsumerFailed, which poisons every tracker in the pool for the rest of the run (issue
        // #143). Nothing can arrive in that state anyway, so the turn waits for a subscription request
        // rather than fetching.
        //
        // Read off a flag this class maintains rather than asking the consumer. `subscription()` and
        // `assignment()` are both synchronized on the state the fetcher and heartbeat contend on, and
        // both allocate a fresh Set — per turn, including every turn that carries records, on the one
        // thread that timestamps every reply.
        //
        // The wait is signalled by requestTopicSubscription and by close, so a topic requested here is
        // picked up at once and shutdown is not delayed.
        if (!subscribedToAnything) {
          awaitWork()
        } else {
          handleRecords(this.consumer.poll(nextPollTimeout))
        }
        if (running.get) updateSubscription()
      }
    } catch {
      case e: WakeupException      =>
        // `close()` wakes the consumer to interrupt a blocked poll, so while shutting down this is the
        // expected way out of the loop and is ignored. A wakeup arriving while the consumer is still
        // running has no legitimate source, so it is latched and reported rather than rethrown — the
        // rethrow this comment used to describe went with #128.
        if (running.get) {
          markConsumerFailed(e)
          this.onFailure(e)
        }
      case _: InterruptedException =>
        // A shutdown signal, not a consumer failure. Latching one here would fail every pending
        // readiness and poison the pool for the rest of the run — the terminal state issue #143 exists
        // to prevent — over an interrupt that was asking this thread to stop. The flag is restored so
        // whoever sent it can still observe it.
        logger.debug("Consumer thread interrupted; treating it as a close request")
        running.set(false)
        Thread.currentThread().interrupt()
      case e: Exception            =>
        // Propagate unexpected exception through the failure callback
        markConsumerFailed(e)
        this.onFailure(e)
    } finally {
      failPendingSubscriptions(new IllegalStateException(DynamicKafkaConsumer.consumerClosedMessage))
      consumer.close()
    }
  }

  override def close(): Unit = {
    this.running.set(false)
    // Wakes an idle turn at once rather than leaving it to wait out the backoff: wakeup() below only
    // interrupts a blocking poll.
    signalWork()
    // The run loop drains the queue when it exits, but close() is also valid on a consumer that was
    // never run: resolve whatever is still pending rather than leaving callers waiting on it.
    failPendingSubscriptions(new IllegalStateException(DynamicKafkaConsumer.consumerClosedMessage))
    this.consumer.wakeup()
  }
}
