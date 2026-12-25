package io.gatling.core.session

/** Puts a session inside groups and reads the response time each of them has accumulated.
  *
  * In this package because `Session.enterGroup` is `private[gatling]`.
  */
object GroupedSession {
  def enter(session: Session, name: String, nowMillis: Long): Session = session.enterGroup(name, nowMillis)

  /** A session inside `groups`, outermost first, all of them entered at `nowMillis`. */
  def in(groups: Seq[String], nowMillis: Long): Session =
    groups.foldLeft(Session("scenario", 1L, null))(enter(_, _, nowMillis))

  /** Accumulated response time in milliseconds, by group hierarchy. */
  def cumulated(session: Session): Map[List[String], Int] =
    session.blockStack.collect { case group: GroupBlock => group.groups -> group.cumulatedResponseTime }.toMap
}
