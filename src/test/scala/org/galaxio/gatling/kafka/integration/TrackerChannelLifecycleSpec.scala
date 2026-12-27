package org.galaxio.gatling.kafka.integration

import io.gatling.core.actor.ActorRef
import org.galaxio.gatling.kafka.client.KafkaMessageTracker
import org.galaxio.gatling.kafka.protocol.KafkaProtocol.{KafkaMatcher, KafkaMessageMatcher}

import scala.annotation.nowarn
import scala.concurrent.duration.{DurationInt, FiniteDuration}

/** A reply topic somebody is using, or is about to use, stays subscribed whatever order releases, acquisitions and the
  * consumer's turns come in; a topic nobody uses is given back.
  */
@nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
class TrackerChannelLifecycleSpec extends munit.FunSuite with LifecycleHarness {

  /** A matcher of its own, so a test can hold several channels on one topic: the pool tells matchers apart by identity. */
  private def newMatcher(): KafkaMatcher = KafkaMessageMatcher(_.key)

  private def acquire(run: Run, matcher: KafkaMatcher, timeout: FiniteDuration = 60.seconds)(
      onReady: ActorRef[KafkaMessageTracker.TrackerMessage] => Unit = _ => (),
  ): Outcome = {
    val outcome = new Outcome
    run.pool.acquireTracker(run.requestTopic, run.replyTopic, matcher, None, timeout)(
      tracker => { outcome.ready.incrementAndGet(); onReady(tracker) },
      error => { outcome.failures.add(error); () },
    )
    outcome
  }

  /** Leaves `matcher` with a channel that has served one request and has nothing in flight. */
  private def establishIdleChannel(run: Run, matcher: KafkaMatcher): Unit = {
    run.requestReply(matcher, "establish")
    run.awaitIdle(matcher)
  }

  test("a request that starts while the topic's last channel is being released still gets its reply") {
    withContainers { kafka =>
      withRun(kafka, "release-race") { run =>
        val matcher = newMatcher()
        establishIdleChannel(run, matcher)

        val gate     = new Gate
        val sweeping = new Thread(() => run.sweep(), "sweeping")
        run.queues.foreach(_.beforeAdd = () => if (Thread.currentThread() eq sweeping) gate.pass())
        sweeping.start()
        gate.awaitArrival("the release")

        val requesting = new Thread(() => run.send(matcher, "during-release"), "requesting")
        requesting.start()
        awaitUntil("the request either has its channel or waits for the release") {
          run.isHeld(matcher) && !requesting.isAlive || requesting.getState == Thread.State.BLOCKED
        }
        gate.open()
        sweeping.join(30000)
        requesting.join(30000)

        run.awaitSubscriptionApplied()
        run.expectOk("during-release")
        run.requestReply(matcher, "after-release")
        run.awaitSubscribed()
      }
    }
  }

  test("releasing one matcher's channel keeps the topic of another whose subscription request is still queued") {
    withContainers { kafka =>
      withRun(kafka, "queued-acquisition") { run =>
        val (idle, pending) = (newMatcher(), newMatcher())
        establishIdleChannel(run, idle)

        val gate = run.holdConsumerInRecord()
        run.send(pending, "queued")
        run.sweep()
        gate.open()

        run.awaitSubscriptionApplied()
        run.expectOk("queued")
        run.requestReply(pending, "after-queued")
        run.awaitSubscribed()
      }
    }
  }

  test("releasing one matcher's channel keeps the topic of another that is subscribed but has no tracker yet") {
    withContainers { kafka =>
      withRun(kafka, "unregistered-acquisition") { run =>
        val (idle, pending) = (newMatcher(), newMatcher())
        establishIdleChannel(run, idle)

        val gate = run.holdContinuation(run.send(pending, "unregistered"))
        run.sweep()
        run.awaitSubscriptionApplied()
        gate.open()

        run.expectOk("unregistered")
        run.requestReply(pending, "after-unregistered")
        run.awaitSubscribed()
      }
    }
  }

  test("a topic given back and requested again stays subscribed even when the consumer takes the two in separate turns") {
    withContainers { kafka =>
      withRun(kafka, "split-turns") { run =>
        val matcher = newMatcher()
        establishIdleChannel(run, matcher)

        // Learn which queue carries removals rather than name it.
        val before   = run.queues.map(_.additions.get())
        run.consumer.removeTopicSubscription("never-subscribed")
        val removals = run.queues.zip(before).collectFirst { case (queue, count) if queue.additions.get() > count => queue }.get
        run.awaitSubscriptionApplied()

        val gate = new Gate
        removals.onEmpty = () => if (run.onConsumerThread) gate.pass()
        gate.awaitArrival("the consumer")
        removals.onEmpty = () => ()
        run.sweep()
        run.send(matcher, "requested-again")
        gate.open()

        run.awaitSubscriptionApplied()
        run.expectOk("requested-again")
        run.requestReply(matcher, "after-requested-again")
        run.awaitSubscribed()
      }
    }
  }

  test("a topic whose last channel went away during an acquisition is given back once that acquisition fails") {
    withContainers { kafka =>
      withRun(kafka, "failed-acquisition") { run =>
        val (idle, pending) = (newMatcher(), newMatcher())
        establishIdleChannel(run, idle)
        run.awaitSubscribed()

        val gate    = run.holdConsumerInRecord()
        val outcome = acquire(run, pending, timeout = 500.millis)()
        run.sweep()
        assert(outcome.awaitFailure().getMessage.contains("Timed out waiting"), s"unexpected: ${outcome.failures}")
        run.sweep()
        gate.open()

        run.awaitSubscriptionApplied()
        run.awaitUnsubscribed()
      }
    }
  }

  test("an idle channel is released with its topic, and the next request builds it again") {
    withContainers { kafka =>
      withRun(kafka, "idle-release") { run =>
        val matcher = newMatcher()
        establishIdleChannel(run, matcher)
        run.awaitSubscribed()

        run.sweep()
        assert(!run.isHeld(matcher), "the idle channel is still held")
        run.awaitUnsubscribed()

        run.requestReply(matcher, "rebuilt")
        run.awaitSubscribed()
      }
    }
  }

  test("one acquisition failing does not give up the topic another is still acquiring") {
    withContainers { kafka =>
      withRun(kafka, "two-acquisitions") { run =>
        val (idle, failing, pending) = (newMatcher(), newMatcher(), newMatcher())
        establishIdleChannel(run, idle)

        val gate = run.holdContinuation(run.send(pending, "surviving"))
        run.clock.onRead = () => if (run.onContinuationThread) throw new IllegalStateException("no tracker")
        assertEquals(acquire(run, failing)().awaitFailure().getMessage, "no tracker")
        run.clock.onRead = () => ()
        run.sweep()
        run.awaitSubscriptionApplied()
        gate.open()

        run.expectOk("surviving")
        run.awaitSubscribed()
      }
    }
  }

  test("an idle channel is released while another matcher is acquiring the same topic") {
    withContainers { kafka =>
      withRun(kafka, "release-beside-acquisition") { run =>
        val (idle, pending) = (newMatcher(), newMatcher())
        establishIdleChannel(run, idle)

        val gate = run.holdContinuation(run.send(pending, "acquiring"))
        run.sweep()
        assert(!run.isHeld(idle), "the idle channel was kept because of the other acquisition")
        gate.open()
      }
    }
  }

  test("an acquisition whose tracker cannot be created fails once and stops holding the topic") {
    withContainers { kafka =>
      withRun(kafka, "tracker-not-created") { run =>
        val (idle, failing) = (newMatcher(), newMatcher())
        establishIdleChannel(run, idle)
        run.awaitSubscribed()

        run.clock.onRead = () => if (run.onContinuationThread) throw new IllegalStateException("no tracker")
        val outcome = acquire(run, failing)()
        outcome.awaitFailure()
        run.clock.onRead = () => ()
        run.sweep()

        run.awaitUnsubscribed()
        assertEquals(outcome.failures.size(), 1, "the failure must be reported once")
        assertEquals(outcome.ready.get(), 0L)
      }
    }
  }

  test("a new channel whose handover fails holds nothing and is released") {
    withContainers { kafka =>
      withRun(kafka, "handover-new") { run =>
        val matcher = newMatcher()
        val outcome = acquire(run, matcher)(_ => throw new IllegalStateException("handover failed"))

        assertEquals(outcome.awaitFailure().getMessage, "handover failed")
        assertEquals(run.references(matcher), 0, "the failed handover still counts as a request in flight")
        run.awaitSubscribed()
        run.sweep()
        assert(!run.isHeld(matcher), "the channel is still held")
        run.awaitUnsubscribed()
        assertEquals(outcome.failures.size(), 1, "the failure must be reported once")
      }
    }
  }

  test("a failed handover gives back its own hold and leaves the request already in flight alone") {
    withContainers { kafka =>
      withRun(kafka, "handover-shared") { run =>
        val matcher = newMatcher()
        run.send(matcher, "in-flight")
        awaitUntil("the first request has its channel")(run.isHeld(matcher))

        val outcome = acquire(run, matcher)(_ => throw new IllegalStateException("handover failed"))
        assertEquals(outcome.awaitFailure().getMessage, "handover failed")
        assertEquals(run.references(matcher), 1, "only the request in flight may hold the channel")

        run.sweep()
        assert(run.isHeld(matcher), "the channel was released under a request in flight")
        run.expectOk("in-flight")

        run.awaitIdle(matcher)
        run.sweep()
        assert(!run.isHeld(matcher), "the channel is still held after its last request")
        assertEquals(outcome.failures.size(), 1, "the failure must be reported once")
      }
    }
  }
}
