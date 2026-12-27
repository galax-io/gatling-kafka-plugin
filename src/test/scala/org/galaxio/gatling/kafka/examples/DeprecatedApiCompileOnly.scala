package org.galaxio.gatling.kafka.examples

import io.gatling.core.Predef._
import io.gatling.core.session.{Expression, ExpressionSuccessWrapper}
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.galaxio.gatling.kafka.Predef._
import org.galaxio.gatling.kafka.actions.{KafkaRequestActionBuilder, KafkaRequestReplyActionBuilder}
import org.galaxio.gatling.kafka.avro4s.serdeAvro4s
import org.galaxio.gatling.kafka.checks.AvroBodyCheckBuilder
import org.galaxio.gatling.kafka.client.{DynamicKafkaConsumer, KafkaMessageTracker, KafkaMessageTrackerPool, KafkaSender}
import org.galaxio.gatling.kafka.protocol.{KafkaComponents, KafkaProtocol, KafkaProtocolBuilder}
import org.galaxio.gatling.kafka.request.builder.{KafkaAttributes, KafkaRequestBuilder, KafkaRequestBuilderBase}
import org.galaxio.gatling.kafka.request.{ConfluentSerdes, KafkaProtocolMessage}

import scala.annotation.nowarn
import scala.concurrent.duration.DurationInt

/** Proves that the compiler warns a user about every deprecated method and type of the 2.x Scala API.
  *
  * Each use has a suppression of its own, and the build fails on a suppression that suppresses nothing. So this file stops
  * compiling as soon as one of these uses gives no warning. Nothing here is ever run.
  *
  * The matchers are named through `KafkaProtocol`, which warns by itself; `DeprecationSpec` checks their own deprecation.
  */
object DeprecatedApiCompileOnly {

  private val payload: Expression[String] = "value".expressionSuccess

  private val topicName: Expression[String] = "topic".expressionSuccess

  final case class Ingredient(name: String)

  private val settings: Map[String, AnyRef] = Map("bootstrap.servers" -> "localhost:9092")

  @nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
  def producerSettingsMap = kafka.producerSettings(settings)

  @nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
  def producerSettingsPairs = kafka.producerSettings("bootstrap.servers" -> "localhost:9092")

  @nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
  def propertiesMap = kafka.properties(settings)

  @nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
  def propertiesPairs = kafka.properties("bootstrap.servers" -> "localhost:9092")

  @nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
  def consumeSettingsMap = producerSettingsMap.consumeSettings(settings)

  @nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
  def consumeSettingsPairs = producerSettingsMap.consumeSettings("bootstrap.servers" -> "localhost:9092")

  @nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
  def withTimeout = consumeSettingsMap.timeout(5.seconds)

  @nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
  def withDefaultTimeout = consumeSettingsMap.withDefaultTimeout

  @nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
  def matchedByValue = propertiesMap.matchByValue

  @nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
  def matchedByMessage = propertiesMap.matchByMessage(_.key)

  @nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
  def topic = kafka("request").topic("topic")

  @nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
  def sentValue = topic.send(payload)

  @nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
  def sentKeyAndValue = topic.send[String, String]("key", "value")

  @nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
  def requestReply = kafka("request").requestReply

  @nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
  def requestTopic = requestReply.requestTopic(topicName)

  @nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
  def replyTopic = requestTopic.replyTopic(topicName)

  @nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
  def requested = replyTopic.send[String, String]("key", "value")

  @nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
  def simple = simpleCheck(_ => true)

  @nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
  def checked = requested.check(simple)

  @nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
  def avro = avroBody[String]

  @nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
  def registrySerde = serdeClass[String]("http://localhost:8081")

  @nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
  def genericSerde = avroSerde

  @nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
  def derivedSerde = serdeAvro4s[Ingredient]

  @nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
  def confluent = ConfluentSerdes.newAvroSerde()

  @nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
  def avroBodyBuilder = AvroBodyCheckBuilder._avroBody[String]

  @nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
  def keyMatcher = KafkaProtocol.KafkaKeyMatcher

  @nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
  def valueMatcher = KafkaProtocol.KafkaValueMatcher

  @nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
  def protocolKey = KafkaProtocol.kafkaProtocolKey

  @nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
  def message(record: ConsumerRecord[Array[Byte], Array[Byte]]) = KafkaProtocolMessage.from(record, None)

  @nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
  def senderFactory = KafkaSender(settings)

  @nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
  def consumerFactory = DynamicKafkaConsumer

  @nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
  def trackerMessages = KafkaMessageTracker

  @nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
  def poolFactory = KafkaMessageTrackerPool

  @nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
  type KafkaProtocolBuilderType = KafkaProtocolBuilder

  @nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
  type KafkaProtocolBuilderKPProducerSettingsStepType = KafkaProtocolBuilder.KPProducerSettingsStep

  @nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
  type KafkaProtocolBuilderKPConsumeSettingsStepType = KafkaProtocolBuilder.KPConsumeSettingsStep

  @nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
  type KafkaProtocolType = KafkaProtocol

  @nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
  type KafkaProtocolKafkaMatcherType = KafkaProtocol.KafkaMatcher

  @nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
  type KafkaProtocolKafkaMessageMatcherType = KafkaProtocol.KafkaMessageMatcher

  @nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
  type KafkaComponentsType = KafkaComponents

  @nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
  type KafkaRequestBuilderBaseType = KafkaRequestBuilderBase

  @nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
  type KafkaRequestBuilderBaseOnlyPublishStepType = KafkaRequestBuilderBase.OnlyPublishStep

  @nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
  type KafkaRequestBuilderType = KafkaRequestBuilder[_, _]

  @nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
  type KafkaAttributesType = KafkaAttributes[_, _]

  @nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
  type KafkaProtocolMessageType = KafkaProtocolMessage

  @nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
  type KafkaRequestActionBuilderType = KafkaRequestActionBuilder[_, _]

  @nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
  type KafkaRequestReplyActionBuilderType = KafkaRequestReplyActionBuilder[_, _]

  @nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
  type KafkaSenderType = KafkaSender

  @nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
  type DynamicKafkaConsumerType = DynamicKafkaConsumer[_, _]

  @nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
  type KafkaMessageTrackerType = KafkaMessageTracker[_, _]

  @nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
  type KafkaMessageTrackerPoolType = KafkaMessageTrackerPool
}
