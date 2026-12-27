package org.galaxio.gatling.kafka.examples

import io.gatling.core.Predef._
import org.galaxio.gatling.kafka.Predef._

/** `kafka` keeps its name in 3.0.0. This file has no suppression, so it stops compiling if either `kafka` is deprecated. */
object NamesThatStayCompileOnly {

  val protocolEntryPoint: Any = kafka

  val requestEntryPoint: Any = kafka("request")
}
