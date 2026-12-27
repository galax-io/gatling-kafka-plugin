package org.galaxio.gatling.kafka.javaapi.request.expressions;

import io.gatling.commons.validation.Validation;
import io.gatling.javaapi.core.internal.Expressions;

import org.apache.kafka.common.serialization.Serde;

/**
 * @deprecated Will be replaced in gatling-kafka-plugin 3.0.0 by the new immutable javaapi.KafkaDsl,
 *     Codec and reply checks.
 */
@Deprecated(since = "2.4.0", forRemoval = true)
@SuppressWarnings("removal")
public abstract class ExpressionBuilder<V> {
    private final JExpression<V> javaExpression;
    private final Class<V> type;
    private final Serde<V> serde;

    protected ExpressionBuilder(JExpression<V> javaExpression, Class<V> type, Serde<V> serde) {
        this.javaExpression = javaExpression;
        this.type = type;
        this.serde = serde;
    }

    public scala.Function1<io.gatling.core.session.Session, Validation<V>> gatlingExpression() {
        return Expressions.javaFunctionToExpression(javaExpression);
    }

    public Class<V> getType() {
        return type;
    }

    public Serde<V> getSerde() {
        return serde;
    }
}
