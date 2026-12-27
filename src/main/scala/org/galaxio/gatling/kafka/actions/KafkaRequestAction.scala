package org.galaxio.gatling.kafka.actions

import io.gatling.commons.stats.{KO, OK, Status}
import io.gatling.commons.util.Clock
import io.gatling.core.CoreComponents
import io.gatling.core.action.Action
import io.gatling.core.actor.ActorRef
import io.gatling.core.controller.throttle.Throttler
import io.gatling.core.session._
import io.gatling.core.stats.StatsEngine
import org.galaxio.gatling.kafka.protocol.KafkaComponents
import org.galaxio.gatling.kafka.request.KafkaProtocolMessage
import org.galaxio.gatling.kafka.request.builder.KafkaAttributes

import java.util.concurrent.atomic.AtomicBoolean
import scala.annotation.nowarn
import scala.reflect.ClassTag
import scala.util.control.NonFatal

@nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
final class KafkaRequestAction[K: ClassTag, V: ClassTag](
    val components: KafkaComponents,
    val attributes: KafkaAttributes[K, V],
    val coreComponents: CoreComponents,
    val next: Action,
    val throttler: Option[ActorRef[Throttler.Command]],
) extends KafkaAction[K, V](attributes, throttler) {

  override def name: String    = genName("kafkaRequest")
  val statsEngine: StatsEngine = coreComponents.statsEngine
  val clock: Clock             = coreComponents.clock

  /** Publishes the record and reports the request exactly once.
    *
    * The producer can signal one record twice, and from two threads: `send` throws after the record was already buffered, and
    * the delivery callback for it follows from the producer's own thread. The first signal is the outcome; a later failure is
    * only logged. A failure is reported the same way whether it was thrown or passed to the callback.
    */
  override def sendKafkaMessage(requestNameString: String, protocolMessage: KafkaProtocolMessage, session: Session): Unit = {
    val requestStartDate = clock.nowMillis
    val reported         = new AtomicBoolean(false)

    def report(status: Status, message: Option[String]): Unit =
      if (reported.compareAndSet(false, true)) {
        val requestEndDate = clock.nowMillis
        statsEngine.logResponse(
          session.scenario,
          session.groups,
          requestNameString,
          startTimestamp = requestStartDate,
          endTimestamp = requestEndDate,
          status,
          None,
          message,
        )
        val timed          = session.logGroupRequestTimings(requestStartDate, requestEndDate)
        next ! (if (status == KO) timed.markAsFailed else timed)
      }

    def reportSendFailure(exception: Throwable): Unit = {
      val errorMessage = KafkaRequestFailureMessages.sendFailure(exception)
      logger.error(errorMessage, exception)
      report(KO, Some(errorMessage))
    }

    try
      components.sender.send(protocolMessage)(
        metadata => {
          report(OK, None)
          if (logger.underlying.isDebugEnabled) {
            logger.debug(
              s"Record sent user=${session.userId} key=${describeBytes(protocolMessage.key)} topic=${metadata.topic()}",
            )
            logger.trace(describeMessage(protocolMessage))
          }
        },
        reportSendFailure,
      )
    catch { case NonFatal(e) => reportSendFailure(e) }
  }
}
