package org.galaxio.examples.javaapi;

import static io.gatling.javaapi.core.CoreDsl.*;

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
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.galaxio.gatling.kafka.javaapi.KafkaDsl;
import org.galaxio.gatling.kafka.javaapi.protocol.KafkaProtocolBuilder;

public class BasicSimulation extends Simulation {

    private final KafkaProtocolBuilder kafkaConf =
            KafkaDsl.kafka().properties(Map.of(ProducerConfig.ACKS_CONFIG, "1"));

    private final KafkaProtocolBuilder kafkaProtocolC =
            KafkaDsl.kafka()
                    .producerSettings(
                            Map.of(
                                    ProducerConfig.ACKS_CONFIG, "1",
                                    ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9093"))
                    .consumeSettings(Map.of("bootstrap.servers", "localhost:9093"))
                    .timeout(Duration.ofSeconds(10));

    private final AtomicInteger c = new AtomicInteger(0);

    private final Iterator<Map<String, Object>> feeder =
            Stream.generate(
                            (Supplier<Map<String, Object>>)
                                    () -> Collections.singletonMap("kekey", c.incrementAndGet()))
                    .iterator();

    private final Headers headers = new RecordHeaders().add("test-header", "test_value".getBytes());

    private final ScenarioBuilder scn =
            scenario("Basic")
                    .feed(feeder)
                    .exec(
                            KafkaDsl.kafka("ReqRep")
                                    .requestReply()
                                    .requestTopic("ex.java.basic.t")
                                    .replyTopic("ex.java.basic.t")
                                    .send(
                                            "#{kekey}",
                                            """
                                    { "m": "dkf" }
                                    """,
                                            headers,
                                            String.class,
                                            String.class)
                                    .check(jsonPath("$.m").is("dkf")));

    {
        setUp(scn.injectOpen(atOnceUsers(5)))
                .protocols(kafkaProtocolC)
                .maxDuration(Duration.ofSeconds(120))
                .assertions(
                        global().allRequests().count().is(5L),
                        global().successfulRequests().percent().is(100.0));
    }
}
