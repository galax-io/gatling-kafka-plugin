package org.galaxio.gatling.kafka.client

import org.apache.kafka.clients.producer.{KafkaProducer, Producer, RecordMetadata}
import org.galaxio.gatling.kafka.request.KafkaProtocolMessage

import scala.jdk.CollectionConverters._

@deprecated(
  "Internal transport layer; will be replaced in gatling-kafka-plugin 3.0.0 by ProducerDispatch and TopicIntake.",
  since = "2.3.0",
)
trait KafkaSender {
  def send(protocolMessage: KafkaProtocolMessage)(
      onSuccess: RecordMetadata => Unit,
      onFailure: Throwable => Unit,
  ): Unit
  def close(): Unit
}

@deprecated(
  "Internal transport layer; will be replaced in gatling-kafka-plugin 3.0.0 by ProducerDispatch and TopicIntake.",
  since = "2.3.0",
)
object KafkaSender {
  private final class Impl(producer: Producer[Array[Byte], Array[Byte]]) extends KafkaSender {
    override def send(
        protocolMessage: KafkaProtocolMessage,
    )(onSuccess: RecordMetadata => Unit, onFailure: Throwable => Unit): Unit = {
      producer.send(
        protocolMessage.toProducerRecord,
        (metadata: RecordMetadata, exception: Throwable) =>
          Option(exception) match {
            case Some(ex) => onFailure(ex)
            case None     => onSuccess(metadata)
          },
      )

    }

    override def close(): Unit =
      producer.close()

  }

  def apply(producerSettings: Map[String, AnyRef]): KafkaSender = {
    val producer = new KafkaProducer[Array[Byte], Array[Byte]](producerSettings.asJava)
    new Impl(producer)
  }
}
