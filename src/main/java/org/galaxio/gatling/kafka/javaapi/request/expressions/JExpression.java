package org.galaxio.gatling.kafka.javaapi.request.expressions;

/**
 * @deprecated Will be replaced in gatling-kafka-plugin 3.0.0 by the new immutable javaapi.KafkaDsl,
 *     Codec and reply checks.
 */
@Deprecated(since = "2.4.0", forRemoval = true)
@SuppressWarnings("removal")
@FunctionalInterface
public interface JExpression<T>
        extends java.util.function.Function<io.gatling.javaapi.core.Session, T> {}
