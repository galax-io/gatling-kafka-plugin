package org.galaxio.gatling.kafka.javaapi;

import static io.gatling.javaapi.core.internal.Expressions.toStringExpression;

import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import io.gatling.commons.validation.Validation;
import io.gatling.core.check.Check;
import io.gatling.core.check.CheckBuilder;
import io.gatling.core.check.CheckMaterializer;
import io.gatling.core.session.Session;

import org.apache.avro.generic.GenericRecord;
import org.apache.avro.generic.IndexedRecord;
import org.apache.avro.specific.SpecificRecord;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.common.utils.Bytes;
import org.galaxio.gatling.kafka.javaapi.checks.KafkaCheckType;
import org.galaxio.gatling.kafka.javaapi.checks.KafkaChecks;
import org.galaxio.gatling.kafka.javaapi.protocol.KafkaProtocolBuilderBase;
import org.galaxio.gatling.kafka.javaapi.request.builder.KafkaRequestBuilderBase;
import org.galaxio.gatling.kafka.javaapi.request.expressions.Builders.AvroExpressionBuilder;
import org.galaxio.gatling.kafka.javaapi.request.expressions.Builders.ByteArrayExpressionBuilder;
import org.galaxio.gatling.kafka.javaapi.request.expressions.Builders.ByteBufferExpressionBuilder;
import org.galaxio.gatling.kafka.javaapi.request.expressions.Builders.BytesExpressionBuilder;
import org.galaxio.gatling.kafka.javaapi.request.expressions.Builders.DoubleExpressionBuilder;
import org.galaxio.gatling.kafka.javaapi.request.expressions.Builders.FloatExpressionBuilder;
import org.galaxio.gatling.kafka.javaapi.request.expressions.Builders.IntegerExpressionBuilder;
import org.galaxio.gatling.kafka.javaapi.request.expressions.Builders.LongExpressionBuilder;
import org.galaxio.gatling.kafka.javaapi.request.expressions.Builders.ShortExpressionBuilder;
import org.galaxio.gatling.kafka.javaapi.request.expressions.Builders.StringExpressionBuilder;
import org.galaxio.gatling.kafka.javaapi.request.expressions.ExpressionBuilder;
import org.galaxio.gatling.kafka.javaapi.request.expressions.JExpression;
import org.galaxio.gatling.kafka.request.ConfluentSerdes$;
import org.galaxio.gatling.kafka.request.KafkaProtocolMessage;

import scala.Function1;

import java.nio.ByteBuffer;
import java.util.Objects;
import java.util.function.Function;

/**
 * The entry points of the Java facade. The class keeps its name in gatling-kafka-plugin 3.0.0, but
 * its methods will be replaced by a new immutable API. Each method carries the deprecation, not the
 * class, so that {@code @SuppressWarnings("removal")} on a simulation also covers its static
 * import.
 */
@SuppressWarnings("removal")
public final class KafkaDsl {

    /**
     * @deprecated Will be replaced in gatling-kafka-plugin 3.0.0 by a new immutable API.
     */
    @Deprecated(since = "2.3.0", forRemoval = true)
    public static <T> JExpression<T> cf(T t) {
        return i -> t;
    }

    /**
     * A key or value computed by a function. Its result is data: it is sent as it is, even if it
     * holds {@code #{...}}.
     *
     * @deprecated Will be replaced in gatling-kafka-plugin 3.0.0 by a new immutable API.
     */
    @Deprecated(since = "2.3.0", forRemoval = true)
    public static ExpressionBuilder<String> stringExp(JExpression<String> f) {
        return new StringExpressionBuilder(f);
    }

    /**
     * A key or value written as a Gatling Expression Language string. It is compiled here, so a
     * malformed expression fails when the scenario is built. {@code null} stands for no value.
     *
     * @deprecated Will be replaced in gatling-kafka-plugin 3.0.0 by a new immutable API.
     */
    @Deprecated(since = "2.3.0", forRemoval = true)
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

    /**
     * @deprecated Will be replaced in gatling-kafka-plugin 3.0.0 by a new immutable API.
     */
    @Deprecated(since = "2.3.0", forRemoval = true)
    public static ExpressionBuilder<Float> floatExp(JExpression<Float> f) {
        return new FloatExpressionBuilder(f);
    }

    /**
     * @deprecated Will be replaced in gatling-kafka-plugin 3.0.0 by a new immutable API.
     */
    @Deprecated(since = "2.3.0", forRemoval = true)
    public static ExpressionBuilder<Float> floatExp(Float v) {
        return floatExp(cf(v));
    }

    /**
     * @deprecated Will be replaced in gatling-kafka-plugin 3.0.0 by a new immutable API.
     */
    @Deprecated(since = "2.3.0", forRemoval = true)
    public static ExpressionBuilder<Double> doubleExp(JExpression<Double> f) {
        return new DoubleExpressionBuilder(f);
    }

    /**
     * @deprecated Will be replaced in gatling-kafka-plugin 3.0.0 by a new immutable API.
     */
    @Deprecated(since = "2.3.0", forRemoval = true)
    public static ExpressionBuilder<Double> doubleExp(Double v) {
        return doubleExp(cf(v));
    }

    /**
     * @deprecated Will be replaced in gatling-kafka-plugin 3.0.0 by a new immutable API.
     */
    @Deprecated(since = "2.3.0", forRemoval = true)
    public static ExpressionBuilder<Short> shortExp(JExpression<Short> f) {
        return new ShortExpressionBuilder(f);
    }

    /**
     * @deprecated Will be replaced in gatling-kafka-plugin 3.0.0 by a new immutable API.
     */
    @Deprecated(since = "2.3.0", forRemoval = true)
    public static ExpressionBuilder<Short> shortExp(Short v) {
        return shortExp(cf(v));
    }

    /**
     * @deprecated Will be replaced in gatling-kafka-plugin 3.0.0 by a new immutable API.
     */
    @Deprecated(since = "2.3.0", forRemoval = true)
    public static ExpressionBuilder<Integer> integerExp(JExpression<Integer> f) {
        return new IntegerExpressionBuilder(f);
    }

    /**
     * @deprecated Will be replaced in gatling-kafka-plugin 3.0.0 by a new immutable API.
     */
    @Deprecated(since = "2.3.0", forRemoval = true)
    public static ExpressionBuilder<Integer> integerExp(Integer v) {
        return integerExp(cf(v));
    }

    /**
     * @deprecated Will be replaced in gatling-kafka-plugin 3.0.0 by a new immutable API.
     */
    @Deprecated(since = "2.3.0", forRemoval = true)
    public static ExpressionBuilder<Long> longExp(JExpression<Long> f) {
        return new LongExpressionBuilder(f);
    }

    /**
     * @deprecated Will be replaced in gatling-kafka-plugin 3.0.0 by a new immutable API.
     */
    @Deprecated(since = "2.3.0", forRemoval = true)
    public static ExpressionBuilder<Long> longExp(Long v) {
        return longExp(cf(v));
    }

    /**
     * @deprecated Will be replaced in gatling-kafka-plugin 3.0.0 by a new immutable API.
     */
    @Deprecated(since = "2.3.0", forRemoval = true)
    public static ExpressionBuilder<ByteBuffer> byteBufferExp(JExpression<ByteBuffer> f) {
        return new ByteBufferExpressionBuilder(f);
    }

    /**
     * @deprecated Will be replaced in gatling-kafka-plugin 3.0.0 by a new immutable API.
     */
    @Deprecated(since = "2.3.0", forRemoval = true)
    public static ExpressionBuilder<ByteBuffer> byteBufferExp(ByteBuffer v) {
        return byteBufferExp(cf(v));
    }

    /**
     * @deprecated Will be replaced in gatling-kafka-plugin 3.0.0 by a new immutable API.
     */
    @Deprecated(since = "2.3.0", forRemoval = true)
    public static ExpressionBuilder<byte[]> byteArrayExp(byte[] v) {
        return byteArrayExp(cf(v));
    }

    /**
     * @deprecated Will be replaced in gatling-kafka-plugin 3.0.0 by a new immutable API.
     */
    @Deprecated(since = "2.3.0", forRemoval = true)
    public static ExpressionBuilder<byte[]> byteArrayExp(JExpression<byte[]> f) {
        return new ByteArrayExpressionBuilder(f);
    }

    /**
     * @deprecated Will be replaced in gatling-kafka-plugin 3.0.0 by a new immutable API.
     */
    @Deprecated(since = "2.3.0", forRemoval = true)
    public static ExpressionBuilder<Bytes> bytesExp(JExpression<Bytes> f) {
        return new BytesExpressionBuilder(f);
    }

    /**
     * @deprecated Will be replaced in gatling-kafka-plugin 3.0.0 by a new immutable API.
     */
    @Deprecated(since = "2.3.0", forRemoval = true)
    public static ExpressionBuilder<Bytes> bytesExp(Bytes v) {
        return bytesExp(cf(v));
    }

    /**
     * @deprecated Will be replaced in gatling-kafka-plugin 3.0.0 by a new immutable API.
     */
    @Deprecated(since = "2.3.0", forRemoval = true)
    public static AvroExpressionBuilder avro(Object o, SchemaRegistryClient client) {
        return avro(cf(o), client);
    }

    /**
     * @deprecated Will be replaced in gatling-kafka-plugin 3.0.0 by a new immutable API.
     */
    @Deprecated(since = "2.3.0", forRemoval = true)
    public static AvroExpressionBuilder avro(JExpression<Object> s, SchemaRegistryClient client) {
        return new AvroExpressionBuilder(s, client);
    }

    /**
     * @deprecated Will be replaced in gatling-kafka-plugin 3.0.0 by a new immutable API.
     */
    @Deprecated(since = "2.3.0", forRemoval = true)
    public static AvroExpressionBuilder avro(
            JExpression<Object> s, Serializer<Object> ser, Deserializer<Object> deser) {
        return new AvroExpressionBuilder(s, ser, deser);
    }

    /**
     * @deprecated Will be replaced in gatling-kafka-plugin 3.0.0 by a new immutable API.
     */
    @Deprecated(since = "2.3.0", forRemoval = true)
    public static KafkaProtocolBuilderBase kafka() {
        return new KafkaProtocolBuilderBase();
    }

    /**
     * @deprecated Will be replaced in gatling-kafka-plugin 3.0.0 by a new immutable API.
     */
    @Deprecated(since = "2.3.0", forRemoval = true)
    public static KafkaRequestBuilderBase kafka(String requestName) {
        return new KafkaRequestBuilderBase(
                org.galaxio.gatling.kafka.Predef.kafka(toStringExpression(requestName)),
                requestName);
    }

    /**
     * @deprecated Will be replaced in gatling-kafka-plugin 3.0.0 by a new immutable API.
     */
    @Deprecated(since = "2.3.0", forRemoval = true)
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

    /**
     * The Scala check builder of an Avro reply, which {@code check} of a Java request-reply does
     * not accept: use {@link #avroBody(Serde)} there.
     *
     * @deprecated Will be replaced in gatling-kafka-plugin 3.0.0 by a new immutable API.
     */
    @Deprecated(since = "2.3.0", forRemoval = true)
    public static CheckBuilder.Find<Object, KafkaProtocolMessage, GenericRecord> avroBody() {
        return new KafkaChecks.SimpleChecksScala()
                .avroBody(org.galaxio.gatling.kafka.javaapi.checks.KafkaChecks.avroSerde());
    }

    /**
     * A check of the Avro record a reply holds, read with the given serde, for {@code check} of a
     * request-reply. The serde decides how the schema is found: one backed by a Schema Registry
     * must be configured before it is passed here. Without {@code transform} the check only
     * requires the reply to be readable.
     *
     * @param serde reads the payload of the reply
     * @param <T> the type the serde reads
     * @deprecated Will be replaced in gatling-kafka-plugin 3.0.0 by a new immutable API.
     */
    @Deprecated(since = "2.3.0", forRemoval = true)
    public static <T> io.gatling.javaapi.core.CheckBuilder.Find<T> avroBody(Serde<T> serde) {
        return new io.gatling.javaapi.core.CheckBuilder.Find.Default<>(
                new KafkaChecks.SimpleChecksScala()
                        .avroBody(Objects.requireNonNull(serde, "serde")),
                KafkaCheckType.Simple,
                Object.class,
                Function.identity());
    }

    /**
     * A serde for Avro records whose schema is already registered in the Schema Registry at {@code
     * schemaRegUrl}: a generated class is read as itself, {@code GenericRecord.class} as a generic
     * record. Nothing is registered, and the serde needs no {@code configure}.
     *
     * @param schemaRegUrl comma-separated Schema Registry base URLs
     * @param type the class of the records
     * @param <T> the type of the records
     * @deprecated Will be replaced in gatling-kafka-plugin 3.0.0 by a new immutable API.
     */
    @Deprecated(since = "2.3.0", forRemoval = true)
    public static <T extends IndexedRecord> Serde<T> avroSerde(String schemaRegUrl, Class<T> type) {
        return ConfluentSerdes$.MODULE$.registrySerde(
                schemaRegUrl, SpecificRecord.class.isAssignableFrom(type));
    }
}
