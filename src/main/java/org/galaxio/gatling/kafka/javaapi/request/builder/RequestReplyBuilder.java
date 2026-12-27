package org.galaxio.gatling.kafka.javaapi.request.builder;

import io.gatling.javaapi.core.ActionBuilder;
import io.gatling.javaapi.core.CheckBuilder;

import org.galaxio.gatling.kafka.javaapi.checks.KafkaChecks;

import java.util.Arrays;
import java.util.List;

/**
 * @deprecated Will be replaced in gatling-kafka-plugin 3.0.0 by the new immutable javaapi.KafkaDsl,
 *     Codec and reply checks.
 */
@Deprecated(since = "2.3.0", forRemoval = true)
@SuppressWarnings("removal")
public class RequestReplyBuilder<K, V> implements ActionBuilder {

    private final org.galaxio.gatling.kafka.actions.KafkaRequestReplyActionBuilder<K, V> wrapped;

    public RequestReplyBuilder(
            org.galaxio.gatling.kafka.actions.KafkaRequestReplyActionBuilder<K, V> wrapped) {
        this.wrapped = wrapped;
    }

    public RequestReplyBuilder<K, V> check(CheckBuilder... checks) {
        return check(Arrays.asList(checks));
    }

    public RequestReplyBuilder<K, V> check(List<CheckBuilder> checks) {
        return new RequestReplyBuilder<>(wrapped.check(KafkaChecks.toScalaChecks(checks)));
    }

    @Override
    public io.gatling.core.action.builder.ActionBuilder asScala() {
        return wrapped;
    }
}
