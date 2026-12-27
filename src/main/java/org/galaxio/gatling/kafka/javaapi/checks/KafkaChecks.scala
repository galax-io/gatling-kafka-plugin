package org.galaxio.gatling.kafka.javaapi.checks

import com.fasterxml.jackson.databind.JsonNode
import io.gatling.core.check._
import io.gatling.core.check.bytes.BodyBytesCheckType
import io.gatling.core.check.jmespath.JmesPathCheckType
import io.gatling.core.check.jsonpath.JsonPathCheckType
import io.gatling.core.check.string.BodyStringCheckType
import io.gatling.core.check.substring.SubstringCheckType
import io.gatling.core.check.xpath.XPathCheckType
import io.gatling.javaapi.core.internal.CoreCheckType
import net.sf.saxon.s9api.XdmNode
import org.apache.avro.generic.GenericRecord
import org.apache.kafka.common.serialization.Serde
import org.galaxio.gatling.kafka.checks.{KafkaCheckMaterializer, KafkaCheckSupport}
import org.galaxio.gatling.kafka.request.KafkaProtocolMessage
import org.galaxio.gatling.kafka.{KafkaCheck, checks}

import java.{util => ju}
import scala.jdk.CollectionConverters._

/** Checks of the 2.x Java facade.
  *
  * @deprecated
  *   Will be replaced in gatling-kafka-plugin 3.0.0 by the new immutable javaapi.KafkaDsl, Codec and reply checks.
  */
@Deprecated(since = "2.3.0", forRemoval = true)
object KafkaChecks {
  class SimpleChecksScala extends KafkaCheckSupport {}

  // `lazy` for the same two reasons as KafkaSerdesImplicits.avroSerde. Deferred, because this object is
  // reached by the Java facade's plain entry points too and constructing a Confluent serde while it
  // initialises would make the optional artifact mandatory for every Java simulation. Stable, because
  // `KafkaChecks.avroSerde().configure(...)` is how a Java user supplies the Schema Registry client —
  // a fresh instance per call would configure a throwaway. Still its own instance, not shared with the
  // Scala DSL, as it has always been.
  lazy val avroSerde: Serde[GenericRecord] = org.galaxio.gatling.kafka.request.ConfluentSerdes.newAvroSerde()

  private def toScalaCheck(javaCheckBuilder: io.gatling.javaapi.core.CheckBuilder): KafkaCheck = {
    val scalaCheck = javaCheckBuilder.asScala
    javaCheckBuilder.`type` match {
      case CoreCheckType.BodyBytes  =>
        scalaCheck
          .asInstanceOf[CheckBuilder[BodyBytesCheckType, Array[Byte]]]
          .build(KafkaCheckMaterializer.bodyBytes)
      case CoreCheckType.BodyString =>
        scalaCheck
          .asInstanceOf[CheckBuilder[BodyStringCheckType, String]]
          .build(KafkaCheckMaterializer.bodyString(io.gatling.core.Predef.configuration))
      case CoreCheckType.Substring  =>
        scalaCheck
          .asInstanceOf[CheckBuilder[SubstringCheckType, String]]
          .build(KafkaCheckMaterializer.substring(io.gatling.core.Predef.configuration))
      case CoreCheckType.XPath      =>
        scalaCheck
          .asInstanceOf[CheckBuilder[XPathCheckType, XdmNode]]
          .build(KafkaCheckMaterializer.xpath(io.gatling.core.Predef.configuration))
      case CoreCheckType.JsonPath   =>
        scalaCheck
          .asInstanceOf[CheckBuilder[JsonPathCheckType, JsonNode]]
          .build(
            KafkaCheckMaterializer.jsonPath(io.gatling.core.Predef.defaultJsonParsers, io.gatling.core.Predef.configuration),
          )
      case CoreCheckType.JmesPath   =>
        scalaCheck
          .asInstanceOf[CheckBuilder[JmesPathCheckType, JsonNode]]
          .build(
            KafkaCheckMaterializer.jmesPath(io.gatling.core.Predef.defaultJsonParsers, io.gatling.core.Predef.configuration),
          )
      case KafkaCheckType.Simple    =>
        scalaCheck
          .asInstanceOf[CheckBuilder[checks.KafkaCheckMaterializer.KafkaMessageCheckType, KafkaProtocolMessage]]
          .build(KafkaCheckMaterializer.kafkaStatusCheck)
      case unknown                  => throw new IllegalArgumentException(s"Kafka DSL doesn't support $unknown")
    }

  }

  def toScalaChecks(javaChecks: ju.List[io.gatling.javaapi.core.CheckBuilder]): Seq[KafkaCheck] =
    javaChecks.asScala.map(toScalaCheck).toSeq

}
