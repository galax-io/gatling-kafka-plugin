package org.galaxio.gatling.kafka

import io.gatling.core.action.Action
import io.gatling.core.actor.{ActorRef, ActorSystem}
import io.gatling.core.controller.throttle.{Hold, Jump, Throttler, Throttling, Throttlings}
import io.gatling.core.session.Session

import java.util.concurrent.atomic.AtomicReference
import scala.concurrent.duration.DurationInt

/** The action after the one under test: keeps every session it is handed, whichever thread hands it over. */
private[kafka] final class CapturingAction extends Action {
  private val captured = new AtomicReference(Vector.empty[Session])

  override def name: String                    = "capturing-next"
  override def !(session: Session): Unit       = execute(session)
  override def execute(session: Session): Unit = { captured.updateAndGet(_ :+ session); () }

  def sessions: Vector[Session] = captured.get()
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
