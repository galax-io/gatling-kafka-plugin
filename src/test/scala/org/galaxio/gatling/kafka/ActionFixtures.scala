package org.galaxio.gatling.kafka

import io.gatling.commons.util.{Clock, DefaultClock}
import io.gatling.commons.validation.Validation
import io.gatling.core.action.Action
import io.gatling.core.action.builder.ActionBuilder
import io.gatling.core.actor.{ActorRef, ActorSystem}
import io.gatling.core.check.{Check, CheckResult}
import io.gatling.core.controller.throttle.{Hold, Jump, Throttler, Throttling, Throttlings}
import io.gatling.core.session.{Expression, Session}
import io.gatling.core.stats.{RecordingStatsEngine, StatsEngine}
import org.galaxio.gatling.kafka.actions.KafkaAction
import org.galaxio.gatling.kafka.request.KafkaProtocolMessage
import org.galaxio.gatling.kafka.request.builder.KafkaAttributes

import java.util.concurrent.atomic.AtomicReference
import scala.annotation.nowarn
import scala.concurrent.duration.DurationInt

/** The action after the one under test: keeps every session it is handed, whichever thread hands it over. */
private[kafka] final class CapturingAction extends Action {
  private val captured = new AtomicReference(Vector.empty[Session])

  override def name: String                    = "capturing-next"
  override def !(session: Session): Unit       = execute(session)
  override def execute(session: Session): Unit = { captured.updateAndGet(_ :+ session); () }

  def sessions: Vector[Session] = captured.get()
}

/** A check that yields `outcome` for any reply. The outcome is evaluated on every check, so it may also throw. */
@nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
private[kafka] final class CheckYielding(outcome: => Validation[CheckResult]) extends KafkaCheck {
  override def check(
      response: KafkaProtocolMessage,
      session: Session,
      preparedCache: java.util.Map[Any, Any],
  ): Validation[CheckResult] = outcome

  override def checkIf(condition: Expression[Boolean]): Check[KafkaProtocolMessage]                                    = this
  override def checkIf(condition: (KafkaProtocolMessage, Session) => Validation[Boolean]): Check[KafkaProtocolMessage] = this
}

private[kafka] object LoadThrottler {

  /** Gatling's own throttler, started, as `throttle(jumpToRps(requestsPerSecond), holdFor(...))` sets it up. */
  def start(actorSystem: ActorSystem, requestsPerSecond: Int): ActorRef[Throttler.Command] = {
    val throttlings = Throttlings(Some(Throttling(List(Jump(requestsPerSecond), Hold(10.minutes)))), Map.empty)
    val throttler   = actorSystem.actorOf(Throttler.actor(throttlings).get)
    throttler ! Throttler.Command.Start
    throttler
  }
}

/** The record a request with string keys and values is turned into, as text. */
private[kafka] final case class BuiltRecord(topic: String, key: Option[String], value: Option[String])

/** Takes the record where the action hands it over, before publishing and request-reply part ways: a request-reply action sends
  * only once its reply topic is assigned, which needs a broker.
  */
@nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
private[kafka] object BuiltRecord {

  private final class RecordingAction(attributes: KafkaAttributes[String, String])
      extends KafkaAction[String, String](attributes, None) {
    private val captured = new AtomicReference(Option.empty[KafkaProtocolMessage])

    override def name: String             = "recording"
    override def clock: Clock             = new DefaultClock
    override def statsEngine: StatsEngine = new RecordingStatsEngine
    override def next: Action             = new CapturingAction

    override def sendKafkaMessage(requestName: String, message: KafkaProtocolMessage, session: Session): Unit =
      captured.set(Some(message))

    def record(session: Session): Validation[BuiltRecord] =
      sendRequest(session).map { _ =>
        val message = captured.get().get
        BuiltRecord(message.producerTopic, Option(message.key).map(new String(_)), Option(message.value).map(new String(_)))
      }
  }

  def of(builder: ActionBuilder, session: Session): Validation[BuiltRecord] =
    new RecordingAction(attributesOf(builder)).record(session)

  /** Found by type, because a produce-only builder keeps its attributes to itself. */
  private def attributesOf(builder: ActionBuilder): KafkaAttributes[String, String] = {
    val field = builder.getClass.getDeclaredFields.find(_.getType == classOf[KafkaAttributes[_, _]]).get
    field.setAccessible(true)
    field.get(builder).asInstanceOf[KafkaAttributes[String, String]]
  }
}
