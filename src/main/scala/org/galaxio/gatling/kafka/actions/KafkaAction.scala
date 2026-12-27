package org.galaxio.gatling.kafka.actions

import io.gatling.commons.validation._
import io.gatling.core.action.RequestAction
import io.gatling.core.actor.ActorRef
import io.gatling.core.controller.throttle.Throttler
import io.gatling.core.session.{Expression, Session}
import io.gatling.core.session.el._
import io.gatling.core.util.NameGen
import org.apache.kafka.common.serialization.Serializer
import org.galaxio.gatling.kafka.KafkaLogging
import org.galaxio.gatling.kafka.request.{KafkaProtocolMessage, KeyAwareSerde}
import org.galaxio.gatling.kafka.request.builder.KafkaAttributes

import scala.annotation.nowarn
import scala.reflect.{ClassTag, classTag}
import scala.util.Try

@nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
abstract class KafkaAction[K: ClassTag, V: ClassTag](
    attributes: KafkaAttributes[K, V],
    throttler: Option[ActorRef[Throttler.Command]],
) extends RequestAction with KafkaLogging with NameGen {

  override def requestName: Expression[String] = attributes.requestName

  override def sendRequest(session: Session): Validation[Unit] = {
    for {
      requestNameString <- requestName(session)
      protocolMessage   <- resolveToProtocolMessage(session)
    } yield throttler
      .fold(sendKafkaMessage(requestNameString, protocolMessage, session))(
        _ ! Throttler.Command
          .ThrottledRequest(session.scenario, () => sendKafkaMessage(requestNameString, protocolMessage, session)),
      )

  }

  private def traverse[T](ovt: Option[Validation[T]]): Validation[Option[T]] =
    ovt.fold(Option.empty[T].success)(_.map(Option[T]))

  private val isStringType: Boolean = classTag[V].runtimeClass.getCanonicalName == "java.lang.String"
  private val isKeyString: Boolean  = classTag[K].runtimeClass.getCanonicalName == "java.lang.String"

  /** Serializes with whatever serializer the scenario configured. One that throws, or cannot be created, yields a failure
    * naming its error and cause.
    */
  private def serialize[T](serializer: => Serializer[? <: T], topic: String, data: T): Validation[Array[Byte]] =
    Try(serializer.asInstanceOf[Serializer[T]].serialize(topic, data))
      .fold[Validation[Array[Byte]]](KafkaRequestFailureMessages.failureCause(_).failure, _.success)

  /** Resolves a string through Gatling's expression language and leaves any other type as it is. */
  private def resolveEl[T](data: T, isString: Boolean, session: Session): Validation[T] =
    if (isString) data.asInstanceOf[String].el[String].apply(session).asInstanceOf[Validation[T]]
    else data.success

  /** A key expression that yields null means a request without a key, the same as no key expression at all. */
  private def serializeKey(topic: String, session: Session): Validation[Option[Array[Byte]]] =
    attributes.keySerde.zip(attributes.key).fold(Option.empty[Array[Byte]].success) { case (serde, expression) =>
      expression(session).flatMap { key =>
        if (key == null) Option.empty[Array[Byte]].success
        else
          resolveEl[K](key, isKeyString, session)
            .flatMap(serialize[K](KeyAwareSerde.keySerializerOf(serde), topic, _))
            .map(Option(_))
      }
    }

  private def serializeValue(topic: String, session: Session): Validation[Array[Byte]] =
    attributes
      .value(session)
      .flatMap(resolveEl[V](_, isStringType, session))
      .flatMap(serialize[V](attributes.valueSerde.serializer(), topic, _))

  /** A request without a key is published with a null key, never an empty one. An empty key is a value: every keyless request
    * would share it as its correlation id (issue #167), and Kafka would place and compact the records as keyed ones.
    */
  private def resolveToProtocolMessage: Expression[KafkaProtocolMessage] = s =>
    for {
      producerTopic <- attributes.producerTopic(s)
      key           <- serializeKey(producerTopic, s)
      consumerTopic <- traverse(attributes.consumerTopic.map(_(s)))
      value         <- serializeValue(producerTopic, s)
      headers       <- traverse(attributes.headers.map(_(s)))
    } yield KafkaProtocolMessage(
      key.orNull,
      value,
      producerTopic,
      consumerTopic.getOrElse(producerTopic),
      headers,
    )

  def sendKafkaMessage(requestNameString: String, protocolMessage: KafkaProtocolMessage, session: Session): Unit
}
