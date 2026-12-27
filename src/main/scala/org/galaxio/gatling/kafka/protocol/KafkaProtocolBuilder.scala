package org.galaxio.gatling.kafka.protocol

import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.common.serialization.Serdes
import org.galaxio.gatling.kafka.protocol.KafkaProtocol._
import org.galaxio.gatling.kafka.request.KafkaProtocolMessage

import scala.concurrent.duration.{DurationInt, FiniteDuration}

object KafkaProtocolBuilder {

  @deprecated(
    "Will be replaced in gatling-kafka-plugin 3.0.0 by kafka.brokers(...), .security(...), .schemaRegistry(...) and new correlation and reply deadline settings. See the Migration Guide.",
    since = "2.3.0",
  )
  def producerSettings(ps: Map[String, AnyRef]): KPProducerSettingsStep = KPProducerSettingsStep(ps)

  @deprecated(
    "Will be replaced in gatling-kafka-plugin 3.0.0 by kafka.brokers(...), .security(...), .schemaRegistry(...) and new correlation and reply deadline settings. See the Migration Guide.",
    since = "2.3.0",
  )
  def producerSettings(pp: (String, AnyRef), pps: (String, AnyRef)*): KPProducerSettingsStep = producerSettings(
    (pp +: pps).toMap,
  )

  @deprecated(
    "Will be replaced in gatling-kafka-plugin 3.0.0 by kafka.brokers(...), .security(...), .schemaRegistry(...) and new correlation and reply deadline settings. See the Migration Guide.",
    since = "2.3.0",
  )
  def properties(producerSettings: Map[String, Object]): KafkaProtocolBuilder =
    KafkaProtocolBuilder(producerSettings, Map.empty, 60.seconds)

  @deprecated(
    "Will be replaced in gatling-kafka-plugin 3.0.0 by kafka.brokers(...), .security(...), .schemaRegistry(...) and new correlation and reply deadline settings. See the Migration Guide.",
    since = "2.3.0",
  )
  def properties(p: (String, AnyRef), ps: (String, AnyRef)*): KafkaProtocolBuilder =
    properties((p +: ps).toMap)

  /** The reply timeout belongs to the consume step, not here: a producer-only protocol never waits for a reply. The `timeout` /
    * `withDefaultTimeout` pair that used to sit on this step was removed in 2.0.0 — no example, test or README recipe reached
    * it. Use `properties(...)` for a produce-only protocol, or continue to `consumeSettings(...)`.
    */
  @deprecated(
    "Will be replaced in gatling-kafka-plugin 3.0.0 by kafka.brokers(...), .security(...), .schemaRegistry(...) and new correlation and reply deadline settings. See the Migration Guide.",
    since = "2.3.0",
  )
  case class KPProducerSettingsStep(producerSettings: Map[String, AnyRef]) {
    @deprecated(
      "Will be replaced in gatling-kafka-plugin 3.0.0 by kafka.brokers(...), .security(...), .schemaRegistry(...) and new correlation and reply deadline settings. See the Migration Guide.",
      since = "2.3.0",
    )
    def consumeSettings(cs: Map[String, AnyRef]): KPConsumeSettingsStep = KPConsumeSettingsStep(producerSettings, cs)

    @deprecated(
      "Will be replaced in gatling-kafka-plugin 3.0.0 by kafka.brokers(...), .security(...), .schemaRegistry(...) and new correlation and reply deadline settings. See the Migration Guide.",
      since = "2.3.0",
    )
    def consumeSettings(cp: (String, AnyRef), cps: (String, AnyRef)*): KPConsumeSettingsStep = consumeSettings(
      (cp +: cps).toMap,
    )
  }

  @deprecated(
    "Will be replaced in gatling-kafka-plugin 3.0.0 by kafka.brokers(...), .security(...), .schemaRegistry(...) and new correlation and reply deadline settings. See the Migration Guide.",
    since = "2.3.0",
  )
  case class KPConsumeSettingsStep(producerSettings: Map[String, AnyRef], consumeSettings: Map[String, AnyRef]) {
    @deprecated(
      "Will be replaced in gatling-kafka-plugin 3.0.0 by kafka.brokers(...), .security(...), .schemaRegistry(...) and new correlation and reply deadline settings. See the Migration Guide.",
      since = "2.3.0",
    )
    def timeout(t: FiniteDuration): KafkaProtocolBuilder = KafkaProtocolBuilder(producerSettings, consumeSettings, t)
    @deprecated(
      "Will be replaced in gatling-kafka-plugin 3.0.0 by kafka.brokers(...), .security(...), .schemaRegistry(...) and new correlation and reply deadline settings. See the Migration Guide.",
      since = "2.3.0",
    )
    def withDefaultTimeout: KafkaProtocolBuilder         = KafkaProtocolBuilder(producerSettings, consumeSettings, 60.seconds)
  }
}

@deprecated(
  "Will be replaced in gatling-kafka-plugin 3.0.0 by kafka.brokers(...), .security(...), .schemaRegistry(...) and new correlation and reply deadline settings. See the Migration Guide.",
  since = "2.3.0",
)
final case class KafkaProtocolBuilder(
    producerSettings: Map[String, AnyRef],
    consumeSettings: Map[String, AnyRef],
    timeout: FiniteDuration,
    messageMatcher: KafkaMatcher = KafkaKeyMatcher,
) {

  @deprecated(
    "Will be replaced in gatling-kafka-plugin 3.0.0 by kafka.brokers(...), .security(...), .schemaRegistry(...) and new correlation and reply deadline settings. See the Migration Guide.",
    since = "2.3.0",
  )
  def matchByValue: KafkaProtocolBuilder =
    messageMatcher(KafkaValueMatcher)

  @deprecated(
    "Will be replaced in gatling-kafka-plugin 3.0.0 by kafka.brokers(...), .security(...), .schemaRegistry(...) and new correlation and reply deadline settings. See the Migration Guide.",
    since = "2.3.0",
  )
  def matchByMessage(keyExtractor: KafkaProtocolMessage => Array[Byte]): KafkaProtocolBuilder =
    messageMatcher(KafkaMessageMatcher(keyExtractor))

  private def messageMatcher(matcher: KafkaMatcher): KafkaProtocolBuilder =
    copy(messageMatcher = matcher)

  private def withDefaultAutoReset(settings: Map[String, AnyRef]): Map[String, AnyRef] =
    if (settings.contains(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG)) settings
    else settings + (ConsumerConfig.AUTO_OFFSET_RESET_CONFIG -> "latest")

  private def withDefaultAutoCommit(settings: Map[String, AnyRef]): Map[String, AnyRef] =
    if (settings.contains(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG)) settings
    else settings + (ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG -> "true")

  def build: KafkaProtocol = {

    val serializers = Map(
      ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG   -> "org.apache.kafka.common.serialization.ByteArraySerializer",
      ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG -> "org.apache.kafka.common.serialization.ByteArraySerializer",
    )

    val consumerSettingsWithDefaults =
      withDefaultAutoCommit(withDefaultAutoReset(consumeSettings)) ++
        Map(
          ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG   -> Serdes.ByteArray().deserializer().getClass.getName,
          ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG -> Serdes.ByteArray().deserializer().getClass.getName,
        )

    KafkaProtocol(producerSettings ++ serializers, consumerSettingsWithDefaults, timeout, messageMatcher)
  }
}
