package org.galaxio.gatling.kafka.javaapi.protocol;

import io.gatling.core.protocol.Protocol;
import io.gatling.javaapi.core.ProtocolBuilder;

import org.galaxio.gatling.kafka.request.KafkaProtocolMessage;

import scala.Function1;

/**
 * @deprecated The class keeps its name in gatling-kafka-plugin 3.0.0, but its methods will be
 *     replaced by a new immutable API.
 */
@Deprecated(since = "2.4.0", forRemoval = true)
@SuppressWarnings("removal")
public class KafkaProtocolBuilder implements ProtocolBuilder {

    private final org.galaxio.gatling.kafka.protocol.KafkaProtocolBuilder wrapped;

    public KafkaProtocolBuilder(org.galaxio.gatling.kafka.protocol.KafkaProtocolBuilder wrapped) {
        this.wrapped = wrapped;
    }

    public KafkaProtocolBuilder matchByValue() {
        return new KafkaProtocolBuilder(wrapped.matchByValue());
    }

    public KafkaProtocolBuilder matchByMessage(
            Function1<KafkaProtocolMessage, byte[]> keyExtractor) {
        return new KafkaProtocolBuilder(wrapped.matchByMessage(keyExtractor));
    }

    @Override
    public Protocol protocol() {
        return wrapped.build();
    }
}
