package org.galaxio.gatling.kafka.protocol

import io.gatling.core.CoreComponents
import io.gatling.core.protocol.ProtocolComponents
import io.gatling.core.session.Session
import org.galaxio.gatling.kafka.client.{KafkaMessageTrackerPool, KafkaSender}

@deprecated(
  "Will be replaced in gatling-kafka-plugin 3.0.0 by kafka.brokers(...), .security(...), .schemaRegistry(...) and new correlation and reply deadline settings. See the Migration Guide.",
  since = "2.3.0",
)
case class KafkaComponents(
    coreComponents: CoreComponents,
    kafkaProtocol: KafkaProtocol,
    trackersPool: Option[KafkaMessageTrackerPool],
    sender: KafkaSender,
) extends ProtocolComponents {

  override def onStart: Session => Session = Session.Identity

  override def onExit: Session => Unit = ProtocolComponents.NoopOnExit
}
