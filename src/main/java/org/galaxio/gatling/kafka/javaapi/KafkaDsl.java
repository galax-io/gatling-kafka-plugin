package org.galaxio.gatling.kafka.javaapi;

import static io.gatling.javaapi.core.internal.Expressions.toStringExpression;

import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import io.gatling.commons.validation.Validation;
import io.gatling.core.check.Check;
import io.gatling.core.check.CheckBuilder;
import io.gatling.core.check.CheckMaterializer;
import io.gatling.core.session.Session;

import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.common.utils.Bytes;
import org.galaxio.gatling.kafka.javaapi.checks.KafkaCheckType;
import org.galaxio.gatling.kafka.javaapi.checks.KafkaChecks;
import org.galaxio.gatling.kafka.javaapi.protocol.KafkaProtocolBuilderBase;
import org.galaxio.gatling.kafka.javaapi.request.builder.KafkaRequestBuilderBase;
import org.galaxio.gatling.kafka.javaapi.request.expressions.Builders.*;
import org.galaxio.gatling.kafka.javaapi.request.expressions.ExpressionBuilder;
import org.galaxio.gatling.kafka.javaapi.request.expressions.JExpression;
import org.galaxio.gatling.kafka.request.KafkaProtocolMessage;

import scala.Function1;

import java.nio.ByteBuffer;
import java.util.function.Function;

/**
 * @deprecated The class keeps its name in gatling-kafka-plugin 3.0.0, but its methods will be
 *     replaced by a new immutable API.
 */
@Deprecated(since = "2.3.0", forRemoval = true)
@SuppressWarnings("removal")
public final class KafkaDsl {

    public static <T> JExpression<T> cf(T t) {
        return i -> t;
    }

    /**
     * A key or value computed by a function. Its result is data: it is sent as it is, even if it
     * holds {@code #{...}}.
     */
    public static ExpressionBuilder<String> stringExp(JExpression<String> f) {
        return new StringExpressionBuilder(f);
    }

    /**
     * A key or value written as a Gatling Expression Language string. It is compiled here, so a
     * malformed expression fails when the scenario is built. {@code null} stands for no value.
     */
    public static ExpressionBuilder<String> stringExp(String v) {
        return v == null ? stringExp(cf(v)) : new ElStringExpressionBuilder(v);
    }

    /** Keeps the compiled expression, so that Gatling's own failures reach the report unchanged. */
    private static final class ElStringExpressionBuilder extends ExpressionBuilder<String> {
        private final Function1<Session, Validation<String>> compiled;

        private ElStringExpressionBuilder(String el) {
            super(cf(el), String.class, Serdes.String());
            this.compiled = toStringExpression(el);
        }

        @Override
        public Function1<Session, Validation<String>> gatlingExpression() {
            return compiled;
        }
    }

    public static ExpressionBuilder<Float> floatExp(JExpression<Float> f) {
        return new FloatExpressionBuilder(f);
    }

    public static ExpressionBuilder<Float> floatExp(Float v) {
        return floatExp(cf(v));
    }

    public static ExpressionBuilder<Double> doubleExp(JExpression<Double> f) {
        return new DoubleExpressionBuilder(f);
    }

    public static ExpressionBuilder<Double> doubleExp(Double v) {
        return doubleExp(cf(v));
    }

    public static ExpressionBuilder<Short> shortExp(JExpression<Short> f) {
        return new ShortExpressionBuilder(f);
    }

    public static ExpressionBuilder<Short> shortExp(Short v) {
        return shortExp(cf(v));
    }

    public static ExpressionBuilder<Integer> integerExp(JExpression<Integer> f) {
        return new IntegerExpressionBuilder(f);
    }

    public static ExpressionBuilder<Integer> integerExp(Integer v) {
        return integerExp(cf(v));
    }

    public static ExpressionBuilder<Long> longExp(JExpression<Long> f) {
        return new LongExpressionBuilder(f);
    }

    public static ExpressionBuilder<Long> longExp(Long v) {
        return longExp(cf(v));
    }

    public static ExpressionBuilder<ByteBuffer> byteBufferExp(JExpression<ByteBuffer> f) {
        return new ByteBufferExpressionBuilder(f);
    }

    public static ExpressionBuilder<ByteBuffer> byteBufferExp(ByteBuffer v) {
        return byteBufferExp(cf(v));
    }

    public static ExpressionBuilder<byte[]> byteArrayExp(byte[] v) {
        return byteArrayExp(cf(v));
    }

    public static ExpressionBuilder<byte[]> byteArrayExp(JExpression<byte[]> f) {
        return new ByteArrayExpressionBuilder(f);
    }

    public static ExpressionBuilder<Bytes> bytesExp(JExpression<Bytes> f) {
        return new BytesExpressionBuilder(f);
    }

    public static ExpressionBuilder<Bytes> bytesExp(Bytes v) {
        return bytesExp(cf(v));
    }

    public static AvroExpressionBuilder avro(Object o, SchemaRegistryClient client) {
        return avro(cf(o), client);
    }

    public static AvroExpressionBuilder avro(JExpression<Object> s, SchemaRegistryClient client) {
        return new AvroExpressionBuilder(s, client);
    }

    public static AvroExpressionBuilder avro(
            JExpression<Object> s, Serializer<Object> ser, Deserializer<Object> deser) {
        return new AvroExpressionBuilder(s, ser, deser);
    }

    public static KafkaProtocolBuilderBase kafka() {
        return new KafkaProtocolBuilderBase();
    }

    public static KafkaRequestBuilderBase kafka(String requestName) {
        return new KafkaRequestBuilderBase(
                org.galaxio.gatling.kafka.Predef.kafka(toStringExpression(requestName)),
                requestName);
    }

    public static io.gatling.javaapi.core.CheckBuilder simpleCheck(
            Function<KafkaProtocolMessage, Boolean> f) {
        return new io.gatling.javaapi.core.CheckBuilder() {
            @Override
            @SuppressWarnings("rawtypes")
            public CheckBuilder<?, ?> asScala() {
                return new CheckBuilder() {
                    @Override
                    public Check<?> build(CheckMaterializer materializer) {
                        return new KafkaChecks.SimpleChecksScala().simpleCheck(f::apply);
                    }
                };
            }

            @Override
            public CheckType type() {
                return KafkaCheckType.Simple;
            }
        };
    }

    public static CheckBuilder.Find<Object, KafkaProtocolMessage, GenericRecord> avroBody() {
        return new KafkaChecks.SimpleChecksScala()
                .avroBody(org.galaxio.gatling.kafka.javaapi.checks.KafkaChecks.avroSerde());
    }
}
