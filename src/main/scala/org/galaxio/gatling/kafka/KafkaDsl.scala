package org.galaxio.gatling.kafka

import io.gatling.core.action.builder.ActionBuilder
import io.gatling.core.session._
import org.apache.kafka.common.header.internals.RecordHeaders
import org.apache.kafka.common.header.{Header, Headers}
import org.galaxio.gatling.kafka.checks.KafkaCheckSupport
import org.galaxio.gatling.kafka.protocol.{KafkaProtocol, KafkaProtocolBuilder}
import org.galaxio.gatling.kafka.request.KafkaSerdesImplicits
import org.galaxio.gatling.kafka.request.builder.{KafkaRequestBuilder, KafkaRequestBuilderBase}

import scala.annotation.nowarn
import scala.jdk.CollectionConverters._

@nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
trait KafkaDsl extends KafkaCheckSupport with KafkaSerdesImplicits {

  val kafka: KafkaProtocolBuilder.type = KafkaProtocolBuilder

  def kafka(requestName: Expression[String]): KafkaRequestBuilderBase =
    KafkaRequestBuilderBase(requestName)

  implicit def kafkaProtocolBuilder2kafkaProtocol(builder: KafkaProtocolBuilder): KafkaProtocol = builder.build

  implicit def kafkaRequestBuilder2ActionBuilder[K, V](builder: KafkaRequestBuilder[K, V]): ActionBuilder = builder.build

  implicit def listHeaderToHeaders(lh: Expression[List[Header]]): Expression[Headers] = lh.map(l => new RecordHeaders(l.asJava))

  implicit def listHeaderToExpression(lh: List[Header]): Expression[Headers] = listHeaderToHeaders(lh.expressionSuccess)

}
