package org.galaxio.examples.javaapi;

import static io.gatling.javaapi.core.CoreDsl.atOnceUsers;
import static io.gatling.javaapi.core.CoreDsl.global;
import static io.gatling.javaapi.core.CoreDsl.scenario;

import io.gatling.javaapi.core.ScenarioBuilder;
import io.gatling.javaapi.core.Simulation;
import java.time.Duration;
import java.util.Collections;
import java.util.Iterator;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.stream.Stream;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.galaxio.gatling.kafka.javaapi.KafkaDsl;
import org.galaxio.gatling.kafka.javaapi.protocol.KafkaProtocolBuilder;
import org.galaxio.gatling.kafka.request.KafkaProtocolMessage;

/**
 * Correlates replies by a function of the message, passed as a method reference and as a lambda.
 *
 * <p>The scenarios run one after the other with one user each: {@code matchByOwnVal} returns the
 * same bytes for every message, so with more requests in flight any reply would match any of them.
 */
public class MatchSimulation extends Simulation {

    private final KafkaProtocolBuilder kafkaProtocolMatchByValue =
            KafkaDsl.kafka()
                    .producerSettings(
                            Map.of(
                                    ProducerConfig.ACKS_CONFIG, "1",
                                    ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9093"))
                    .consumeSettings(Map.of("bootstrap.servers", "localhost:9093"))
                    .timeout(Duration.ofSeconds(10))
                    .matchByValue();

    /**
     * Extracts the correlation id. Called for every message sent and for every message received.
     */
    private byte[] matchByOwnVal(KafkaProtocolMessage message) {
        return "Custom Message".getBytes();
    }

    private final KafkaProtocolBuilder kafkaProtocolMatchByMessage =
            KafkaDsl.kafka()
                    .producerSettings(
                            Map.of(
                                    ProducerConfig.ACKS_CONFIG, "1",
                                    ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9093"))
                    .consumeSettings(Map.of("bootstrap.servers", "localhost:9093"))
                    .timeout(Duration.ofSeconds(10))
                    .matchByMessage(this::matchByOwnVal);

    private final KafkaProtocolBuilder kafkaProtocolMatchByLambda =
            KafkaDsl.kafka()
                    .producerSettings(
                            Map.of(
                                    ProducerConfig.ACKS_CONFIG, "1",
                                    ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9093"))
                    .consumeSettings(Map.of("bootstrap.servers", "localhost:9093"))
                    .timeout(Duration.ofSeconds(10))
                    .matchByMessage(message -> message.key());

    private final AtomicInteger c = new AtomicInteger(0);
    private final Iterator<Map<String, Object>> feeder =
            Stream.generate(
                            (Supplier<Map<String, Object>>)
                                    () -> Collections.singletonMap("kekey", c.incrementAndGet()))
                    .iterator();

    private ScenarioBuilder requestReply(String name) {
        return scenario(name)
                .feed(feeder)
                .exec(
                        KafkaDsl.kafka("ReqRep")
                                .requestReply()
                                .requestTopic("ex.java.match.t")
                                .replyTopic("ex.java.match.t")
                                .send(
                                        "#{kekey}",
                                        """
                                    { "m": "dkf" }
                                    """));
    }

    {
        setUp(
                        requestReply("Method reference")
                                .injectOpen(atOnceUsers(1))
                                .protocols(kafkaProtocolMatchByMessage)
                                .andThen(
                                        requestReply("Lambda")
                                                .injectOpen(atOnceUsers(1))
                                                .protocols(kafkaProtocolMatchByLambda)))
                .maxDuration(Duration.ofSeconds(120))
                .assertions(
                        global().allRequests().count().is(2L),
                        global().successfulRequests().percent().is(100.0));
    }
}
