package org.galaxio.gatling.kafka.checks

import io.gatling.commons.validation._
import io.gatling.core.check.CheckBuilder.Find
import io.gatling.core.check.{CheckBuilder, Extractor}
import io.gatling.core.session.ExpressionSuccessWrapper
import org.apache.kafka.common.serialization.Serde
import org.galaxio.gatling.kafka.actions.KafkaRequestFailureMessages
import org.galaxio.gatling.kafka.checks.KafkaCheckMaterializer.KafkaMessageCheckType
import org.galaxio.gatling.kafka.request.KafkaProtocolMessage

import scala.util.Try

/** Builds the check behind `avroBody`.
  *
  * The absent-payload guard belongs in the extractor. This is what `KafkaCheckSupport.avroBody` and the Java facade actually
  * reach: they materialize through `kafkaStatusCheckMaterializer`, whose preparer is the identity, so the extractor gets the
  * raw message and nothing upstream has looked at the payload. Guarding a preparer instead left a tombstone under `avroBody`
  * reporting Gatling's generic "found nothing" while every other content check named the absent payload (issue #168, FR-009).
  *
  * A deserializer's error is reported by `KafkaRequestFailureMessages.failureCause`: Gatling's own `toValidation` keeps the
  * deepest cause only, which drops the message of the exception the `Serde` threw.
  */
@deprecated(
  "Will be replaced in gatling-kafka-plugin 3.0.0 by Codec.* and new reply checks. See the Migration Guide.",
  since = "2.3.0",
)
object AvroBodyCheckBuilder {

  def _avroBody[T: Serde]: CheckBuilder.Find[KafkaMessageCheckType, KafkaProtocolMessage, T] = {
    val tExtractor = new Extractor[KafkaProtocolMessage, T] {
      val name                                                         = "avroBody"
      val arity                                                        = "find"
      def apply(prepared: KafkaProtocolMessage): Validation[Option[T]] =
        KafkaMessagePreparer.withPayload(prepared) {
          Try(Option(implicitly[Serde[T]].deserializer().deserialize(prepared.consumerTopic, prepared.value)))
            .fold[Validation[Option[T]]](KafkaRequestFailureMessages.failureCause(_).failure, _.success)
        }
    }.expressionSuccess

    new Find.Default[KafkaMessageCheckType, KafkaProtocolMessage, T](tExtractor, displayActualValue = true)
  }
}
