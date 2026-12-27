package org.galaxio.gatling.kafka.request.builder

import io.gatling.core.session._
import org.apache.kafka.common.header.{Header, Headers}
import org.apache.kafka.common.serialization.Serde
import org.galaxio.gatling.kafka.actions.KafkaRequestReplyActionBuilder
import org.galaxio.gatling.kafka.Predef._

import scala.reflect.ClassTag

object KafkaRequestBuilderBase {

  @deprecated(
    "Will be replaced in gatling-kafka-plugin 3.0.0 by kafka(\"...\").produce(...), .call(...), .expect(...) and kafka.mark(...). See the Migration Guide.",
    since = "2.4.0",
  )
  final case class OnlyPublishStep(requestName: Expression[String], producerTopic: Expression[String]) {
    @deprecated(
      "Will be replaced in gatling-kafka-plugin 3.0.0 by kafka(\"...\").produce(...), .call(...), .expect(...) and kafka.mark(...). See the Migration Guide.",
      since = "2.4.0",
    )
    def send[V: Serde: ClassTag](value: Expression[V]): KafkaRequestBuilder[Nothing, V] =
      KafkaRequestBuilder[Nothing, V](
        KafkaAttributes(
          requestName = requestName,
          producerTopic = producerTopic,
          consumerTopic = None,
          key = None,
          value = value,
          headers = None,
          keySerde = None,
          valueSerde = implicitly[Serde[V]],
          checks = List.empty,
        ),
      )

    @deprecated(
      "Will be replaced in gatling-kafka-plugin 3.0.0 by kafka(\"...\").produce(...), .call(...), .expect(...) and kafka.mark(...). See the Migration Guide.",
      since = "2.4.0",
    )
    def send[K: Serde: ClassTag, V: Serde: ClassTag](
        key: Expression[K],
        value: Expression[V],
        headers: Expression[Headers] = List.empty[Header],
    ): KafkaRequestBuilder[K, V] =
      KafkaRequestBuilder(
        KafkaAttributes(
          requestName = requestName,
          producerTopic = producerTopic,
          consumerTopic = None,
          key = Option(key),
          value = value,
          headers = Option(headers),
          keySerde = Option(implicitly[Serde[K]]),
          valueSerde = implicitly[Serde[V]],
          checks = List.empty,
        ),
      )
  }

}

// A request names its producer topic before it names its payload: `kafka(name).topic(t).send(...)` for
// produce-only, `kafka(name).requestReply.requestTopic(rt).replyTopic(ct).send(...)` for request-reply.
// The topic-less `send(...)` family that used to sit here built actions with no producer topic, which
// failed at send time for every scenario that reached them, and was removed in 2.0.0.
@deprecated(
  "Will be replaced in gatling-kafka-plugin 3.0.0 by kafka(\"...\").produce(...), .call(...), .expect(...) and kafka.mark(...). See the Migration Guide.",
  since = "2.4.0",
)
case class KafkaRequestBuilderBase(requestName: Expression[String]) {

  @deprecated(
    "Will be replaced in gatling-kafka-plugin 3.0.0 by kafka(\"...\").produce(...), .call(...), .expect(...) and kafka.mark(...). See the Migration Guide.",
    since = "2.4.0",
  )
  def topic(producerTopic: Expression[String]): KafkaRequestBuilderBase.OnlyPublishStep =
    KafkaRequestBuilderBase.OnlyPublishStep(requestName, producerTopic)

  @deprecated(
    "Will be replaced in gatling-kafka-plugin 3.0.0 by kafka(\"...\").produce(...), .call(...), .expect(...) and kafka.mark(...). See the Migration Guide.",
    since = "2.4.0",
  )
  def requestReply: ReqRepBase.type = ReqRepBase

  @deprecated(
    "Will be replaced in gatling-kafka-plugin 3.0.0 by kafka(\"...\").produce(...), .call(...), .expect(...) and kafka.mark(...). See the Migration Guide.",
    since = "2.4.0",
  )
  object ReqRepBase {
    @deprecated(
      "Will be replaced in gatling-kafka-plugin 3.0.0 by kafka(\"...\").produce(...), .call(...), .expect(...) and kafka.mark(...). See the Migration Guide.",
      since = "2.4.0",
    )
    case class RROutTopicStep(producerTopic: Expression[String], consumerTopic: Expression[String]) {
      @deprecated(
        "Will be replaced in gatling-kafka-plugin 3.0.0 by kafka(\"...\").produce(...), .call(...), .expect(...) and kafka.mark(...). See the Migration Guide.",
        since = "2.4.0",
      )
      def send[K: Serde: ClassTag, V: Serde: ClassTag](
          key: Expression[K],
          payload: Expression[V],
          headers: Expression[Headers] = List.empty[Header].expressionSuccess,
      ): KafkaRequestReplyActionBuilder[K, V] = {
        KafkaRequestReplyActionBuilder[K, V](
          KafkaAttributes[K, V](
            requestName,
            producerTopic,
            Option(consumerTopic),
            Option(key),
            payload,
            Option(headers),
            Option(implicitly[Serde[K]]),
            implicitly[Serde[V]],
            List.empty,
          ),
        )
      }
    }

    @deprecated(
      "Will be replaced in gatling-kafka-plugin 3.0.0 by kafka(\"...\").produce(...), .call(...), .expect(...) and kafka.mark(...). See the Migration Guide.",
      since = "2.4.0",
    )
    case class RRInTopicStep(producerTopic: Expression[String]) {
      @deprecated(
        "Will be replaced in gatling-kafka-plugin 3.0.0 by kafka(\"...\").produce(...), .call(...), .expect(...) and kafka.mark(...). See the Migration Guide.",
        since = "2.4.0",
      )
      def replyTopic(consumerTopic: Expression[String]): RROutTopicStep = RROutTopicStep(producerTopic, consumerTopic)
    }
    @deprecated(
      "Will be replaced in gatling-kafka-plugin 3.0.0 by kafka(\"...\").produce(...), .call(...), .expect(...) and kafka.mark(...). See the Migration Guide.",
      since = "2.4.0",
    )
    def requestTopic(rt: Expression[String]): RRInTopicStep = RRInTopicStep(rt)

  }

}
