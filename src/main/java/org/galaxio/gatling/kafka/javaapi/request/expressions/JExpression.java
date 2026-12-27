package org.galaxio.gatling.kafka.javaapi.request.expressions;

/**
 * @deprecated Will be replaced in gatling-kafka-plugin 3.0.0 by the new immutable javaapi.KafkaDsl,
 *     Codec and reply checks.
 */
@Deprecated(since = "2.3.0", forRemoval = true)
@FunctionalInterface
public interface JExpression<T>
        extends java.util.function.Function<io.gatling.javaapi.core.Session, T> {}
