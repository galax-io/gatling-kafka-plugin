package org.galaxio.gatling.kafka.request

import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.header.Headers
import org.apache.kafka.common.header.internals.RecordHeaders
import org.galaxio.gatling.kafka.jmh.JmhBenchmark
import org.openjdk.jmh.annotations.Benchmark

import java.nio.charset.StandardCharsets
import scala.annotation.nowarn

@nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
class KafkaHotPathBenchmark extends JmhBenchmark {

  private val keyBytes: Array[Byte]   = "order-42".getBytes(StandardCharsets.UTF_8)
  private val valueBytes: Array[Byte] = """{"id":42,"status":"ok"}""".getBytes(StandardCharsets.UTF_8)

  private val headers: Headers = {
    val h = new RecordHeaders()
    h.add("trace-id", "trace-123".getBytes(StandardCharsets.UTF_8))
    h.add("tenant", "acme".getBytes(StandardCharsets.UTF_8))
    h
  }

  private val messageNoHeaders: KafkaProtocolMessage =
    KafkaProtocolMessage(keyBytes, valueBytes, "input-topic", "output-topic", None)

  private val messageWithHeaders: KafkaProtocolMessage =
    KafkaProtocolMessage(keyBytes, valueBytes, "input-topic", "output-topic", Some(headers))

  private val consumerRecord: ConsumerRecord[Array[Byte], Array[Byte]] =
    new ConsumerRecord[Array[Byte], Array[Byte]]("output-topic", 0, 100L, keyBytes, valueBytes)

  private val inputTopic: Option[String] = Some("input-topic")

  @Benchmark
  def toProducerRecordNoHeaders(): ProducerRecord[Array[Byte], Array[Byte]] =
    messageNoHeaders.toProducerRecord

  @Benchmark
  def toProducerRecordWithHeaders(): ProducerRecord[Array[Byte], Array[Byte]] =
    messageWithHeaders.toProducerRecord

  @Benchmark
  def fromConsumerRecord(): KafkaProtocolMessage =
    KafkaProtocolMessage.from(consumerRecord, inputTopic)
}
