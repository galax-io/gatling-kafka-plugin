package org.galaxio.gatling.kafka.actions

import io.gatling.commons.stats.KO
import io.gatling.commons.util.Clock
import io.gatling.core.CoreComponents
import io.gatling.core.action.Action
import io.gatling.core.actor.ActorRef
import io.gatling.core.controller.throttle.Throttler
import io.gatling.core.session.Session
import io.gatling.core.stats.StatsEngine
import org.galaxio.gatling.kafka.client.{KafkaMessageTracker, KafkaMessageTrackerPool}
import org.galaxio.gatling.kafka.protocol.KafkaComponents
import org.galaxio.gatling.kafka.request.KafkaProtocolMessage
import org.galaxio.gatling.kafka.request.builder.KafkaAttributes

import java.util.concurrent.atomic.AtomicLong
import scala.annotation.nowarn
import scala.reflect.ClassTag
import scala.util.control.NonFatal
import scala.util.{Failure, Success, Try}

private object KafkaRequestReplyAction {

  /** Makes each registration distinguishable from others that share its match id.
    *
    * One counter for the whole process: steps with the same reply topic and matcher share a tracker, so counters of their own
    * would give their registrations the same tokens.
    */
  private val registrationToken = new AtomicLong(0L)
}

@nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
class KafkaRequestReplyAction[K: ClassTag, V: ClassTag](
    components: KafkaComponents,
    attributes: KafkaAttributes[K, V],
    coreComponents: CoreComponents,
    val next: Action,
    throttler: Option[ActorRef[Throttler.Command]],
) extends KafkaAction[K, V](attributes, throttler) {

  override def name: String    = genName("kafkaRequestReply")
  val statsEngine: StatsEngine = coreComponents.statsEngine
  val clock: Clock             = coreComponents.clock

  // A precondition, checked once here rather than branched on per request.
  //
  // Gatling runs this while it materialises the scenario, from `KafkaRequestReplyActionBuilder.build`, so a
  // scenario whose protocol has no consumer settings refuses to start instead of issuing one KO per virtual
  // user. The old branch answered the same question for every request, with a near-zero interval each time,
  // and the answer could never change: it depends on protocol configuration and on no session data
  // (issue #227).
  //
  // Scoped to this action deliberately. Absent consumer configuration is the produce-only shape
  // `KafkaProtocolBuilder.properties(...)` documents; publishing goes through `KafkaRequestAction`, which
  // never reads the tracker pool, and must stay unaffected.
  //
  // `getOrElse(throw …)` rather than `require`: `Predef.require` prefixes its message with
  // "requirement failed: ", which would reach the operator ahead of wording chosen to be read, and it
  // leaves the `.get` beside it guarded only by statement order. One expression is both the guard and the
  // use, and the exception type is the same one the producer-side precondition throws.
  private val trackers: KafkaMessageTrackerPool =
    components.trackersPool.getOrElse(
      throw new IllegalArgumentException(KafkaRequestFailureMessages.consumerSettingsRequired),
    )

  /** Registers the request with the tracker of its reply channel and hands the record to the producer.
    *
    * Acquire, register, then send, in that order. A record is answerable as soon as it is sent, so sending first would let a
    * fast reply arrive before anything waits for it and be discarded (issue #191). Acquisition is asynchronous and does not
    * block the virtual user (issue #163).
    *
    * '''Who reports the outcome.''' Until the request is registered it is this action: a request the matcher yields no
    * correlation id for, because it returned null or failed, and a request whose reply channel cannot be acquired are rejected
    * here and never published. The first is decided before acquisition, so it holds no channel (issue #167). From registration
    * on it is the tracker alone, which also gives the channel back; a failed send is therefore passed to it, never reported
    * from here, or the request would end twice.
    *
    * '''What a rejection reports.''' A name of its own and its real interval. The name is the only field that keeps the sample
    * out of the declared request's response times (issue #227), and the interval stays out of the enclosing groups' as well,
    * because the system under test was never measured.
    *
    * '''What a request is measured from.''' The handover to the producer: channel acquisition is not charged to the reply
    * budget, and the produce leg is part of the reported time.
    */
  override def sendKafkaMessage(requestNameString: String, protocolMessage: KafkaProtocolMessage, session: Session): Unit = {
    val requestStartDate = clock.nowMillis
    val consumerTopic    = protocolMessage.consumerTopic
    val matcher          = components.kafkaProtocol.messageMatcher

    def reportRejection(kind: KafkaRequestFailureMessages.RejectionKind, message: String): Unit = {
      val requestEndDate = clock.nowMillis
      statsEngine.logResponse(
        session.scenario,
        session.groups,
        KafkaRequestFailureMessages.rejectedRequestName(requestNameString, kind),
        requestStartDate,
        requestEndDate,
        KO,
        None,
        Some(message),
      )
      next ! session.markAsFailed
    }

    def registerAndSend(id: Array[Byte])(tracker: ActorRef[KafkaMessageTracker.TrackerMessage]): Unit = {
      val token = KafkaRequestReplyAction.registrationToken.incrementAndGet()
      tracker ! KafkaMessageTracker
        .MessagePublished(
          id,
          clock.nowMillis,
          components.kafkaProtocol.timeout.toMillis,
          attributes.checks,
          session,
          next,
          requestNameString,
          onComplete = () => trackers.releaseTracker(consumerTopic, matcher),
          token = token,
        )

      def failSend(e: Throwable): Unit = {
        val cause = KafkaRequestFailureMessages.failureCause(e)
        logger.error(cause, e)
        tracker ! KafkaMessageTracker.SendFailed(id, cause, token)
      }

      try
        components.sender.send(protocolMessage)(
          rm =>
            if (logger.underlying.isDebugEnabled) {
              logMessage(
                s"Record sent user=${session.userId} key=${describeBytes(protocolMessage.key)} topic=${rm.topic()}",
                protocolMessage,
              )
            },
          failSend,
        )
      catch { case NonFatal(e) => failSend(e) }
    }

    Try(matcher.requestMatch(protocolMessage)) match {
      case Failure(e)    =>
        val message = KafkaRequestFailureMessages.correlationIdFailed(KafkaRequestFailureMessages.matcherName(matcher), e)
        logger.error(message, e)
        reportRejection(KafkaRequestFailureMessages.RejectionKind.NoCorrelationId, message)
      case Success(null) =>
        val message = KafkaRequestFailureMessages
          .missingCorrelationId(
            KafkaRequestFailureMessages.matcherName(matcher),
            KafkaRequestFailureMessages.remedyFor(matcher),
          )
        logger.error(message)
        reportRejection(KafkaRequestFailureMessages.RejectionKind.NoCorrelationId, message)
      case Success(id)   =>
        trackers.acquireTracker(
          protocolMessage.producerTopic,
          consumerTopic,
          matcher,
          None,
          components.kafkaProtocol.timeout,
        )(
          registerAndSend(id),
          e => {
            val cause = KafkaRequestFailureMessages.failureCause(e)
            logger.error(cause, e)
            reportRejection(KafkaRequestFailureMessages.RejectionKind.NoReplyChannel, cause)
          },
        )
    }
  }
}
