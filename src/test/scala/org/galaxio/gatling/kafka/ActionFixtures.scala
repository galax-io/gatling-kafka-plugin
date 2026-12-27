package org.galaxio.gatling.kafka

import io.gatling.commons.validation.Validation
import io.gatling.core.action.Action
import io.gatling.core.actor.{ActorRef, ActorSystem}
import io.gatling.core.check.{Check, CheckResult}
import io.gatling.core.controller.throttle.{Hold, Jump, Throttler, Throttling, Throttlings}
import io.gatling.core.session.{Expression, Session}
import org.galaxio.gatling.kafka.request.KafkaProtocolMessage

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
