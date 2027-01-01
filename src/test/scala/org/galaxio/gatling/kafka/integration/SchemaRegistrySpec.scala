package org.galaxio.gatling.kafka.integration

import com.dimafeng.testcontainers.{ConfluentKafkaContainer, ContainerDef}
import io.confluent.kafka.schemaregistry.avro.AvroSchema
import io.confluent.kafka.schemaregistry.client.CachedSchemaRegistryClient
import io.gatling.commons.stats.{OK, Status}
import io.gatling.commons.validation._
import io.gatling.core.session.el._
import io.gatling.core.session.{Expression, Session}
import io.netty.channel.DefaultEventLoop
import org.apache.avro.generic.{GenericData, GenericRecord}
import org.apache.avro.{Schema, SchemaBuilder}
import org.apache.kafka.common.errors.SerializationException
import org.apache.kafka.common.serialization.{Serde, Serdes}
import org.galaxio.gatling.kafka.actions.{KafkaRequestAction, KafkaRequestReplyAction}
import org.galaxio.gatling.kafka.protocol.KafkaProtocol.KafkaKeyMatcher
import org.galaxio.gatling.kafka.protocol.{KafkaComponents, KafkaProtocol}
import org.galaxio.gatling.kafka.request.builder.KafkaAttributes
import org.galaxio.gatling.kafka.request.generated.Order
import org.galaxio.gatling.kafka.request.{ConfluentSerdes, TrustedAvroClasses}
import org.galaxio.gatling.kafka.{CapturingAction, KafkaCheck, Predef}
import org.testcontainers.containers.wait.strategy.Wait
import org.testcontainers.containers.{GenericContainer, Network}
import org.testcontainers.utility.DockerImageName

import java.util.concurrent.TimeUnit
import scala.annotation.nowarn
import scala.concurrent.duration.DurationInt
import scala.jdk.CollectionConverters._
import scala.reflect.ClassTag

/** Requests with Avro keys and values against a real broker and a real Schema Registry.
  *
  * The registry only holds what a test registered itself, so a subject nobody registered here was registered by the plugin.
  */
@nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
class SchemaRegistrySpec extends munit.FunSuite with LifecycleHarness {

  private final class Registry
      extends GenericContainer[Registry](DockerImageName.parse("confluentinc/cp-schema-registry:7.9.5"))

  private val Requests     = 20
  private val RegistryPort = 8081

  private val keySchema: Schema   = SchemaBuilder.record("OrderKey").fields().requiredString("id").endRecord()
  private val valueSchema: Schema = SchemaBuilder.record("Order").fields().requiredString("item").endRecord()

  private val network  = Network.newNetwork()
  private val registry = new Registry()
    .withNetwork(network)
    .withExposedPorts(RegistryPort)
    .withEnv("SCHEMA_REGISTRY_HOST_NAME", "registry")
    .withEnv("SCHEMA_REGISTRY_LISTENERS", s"http://0.0.0.0:$RegistryPort")
    .withEnv("SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS", "PLAINTEXT://kafka:19092")
    .waitingFor(Wait.forHttp("/subjects").forStatusCode(200))

  override val containerDef: ContainerDef { type Container = ConfluentKafkaContainer } =
    new ContainerDef {
      override type Container = ConfluentKafkaContainer

      override def createContainer(): ConfluentKafkaContainer = {
        val container = ConfluentKafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.9.5"))
        container.container.withEnv("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false")
        container.container.withNetwork(network)
        container.container.withListener("kafka:19092")
        container
      }
    }

  override def afterContainersStart(kafka: ConfluentKafkaContainer): Unit = {
    super.afterContainersStart(kafka)
    registry.start()
  }

  override def afterAll(): Unit = {
    registry.stop()
    super.afterAll()
    network.close()
  }

  private def url: String = s"http://${registry.getHost}:${registry.getMappedPort(RegistryPort)}"

  private lazy val registryClient = new CachedSchemaRegistryClient(url, 16)

  private def subjects: Set[String] = registryClient.getAllSubjects.asScala.toSet

  private def register(subject: String, schema: Schema): Unit = {
    registryClient.register(subject, new AvroSchema(schema))
    ()
  }

  private def record(schema: Schema, field: String, text: String): GenericRecord = {
    val record = new GenericData.Record(schema)
    record.put(field, text)
    record
  }

  private def keyOf(id: String): GenericRecord     = record(keySchema, "id", id)
  private def valueOf(item: String): GenericRecord = record(valueSchema, "item", item)

  private val avroKey: Expression[GenericRecord]   = session => keyOf(session("id").as[String]).success
  private val avroValue: Expression[GenericRecord] = session => valueOf(session("id").as[String]).success

  private def registrySerde(addresses: String = url): Serde[GenericRecord] =
    ConfluentSerdes.schemaRegistrySerde[GenericRecord](addresses)

  private def sessionOf(id: String): Session = Session("scenario", 1L, null).set("id", id)

  /** Requests on one topic, which answers a request-reply with the very record that was sent. */
  private final class Requesting[K: ClassTag, V: ClassTag](
      run: Run,
      topic: String,
      key: (Expression[K], Serde[K]),
      value: (Expression[V], Serde[V]),
      checks: List[KafkaCheck] = Nil,
  ) {
    val next = new CapturingAction

    private val components = KafkaComponents(
      run.coreComponents,
      KafkaProtocol(producerSettings(run.bootstrap), consumerSettings(run.bootstrap, run.group), 30.seconds, KafkaKeyMatcher),
      Some(run.pool),
      run.sender,
    )

    private def attributes(name: String) = KafkaAttributes[K, V](
      requestName = _ => name.success,
      producerTopic = _ => topic.success,
      consumerTopic = None,
      key = Some(key._1),
      value = value._1,
      headers = None,
      keySerde = Some(key._2),
      valueSerde = value._2,
      checks = checks,
    )

    val publish      = new KafkaRequestAction[K, V](components, attributes("publish"), run.coreComponents, next, None)
    val requestReply = new KafkaRequestReplyAction[K, V](components, attributes("ask"), run.coreComponents, next, None)
  }

  test("an Avro key and an Avro value are each found under their own subject") {
    withContainers { kafka =>
      withRun(kafka, "both") { run =>
        register(s"${run.requestTopic}-key", keySchema)
        register(s"${run.requestTopic}-value", valueSchema)
        val serde        = registrySerde()
        val requesting   = new Requesting(run, run.requestTopic, avroKey -> serde, avroValue -> serde)
        val publishedIds = (1 to Requests).map(n => s"publish-$n")
        val asked        = (1 to Requests).map(n => s"ask-$n")

        assertEquals(publishedIds.map(id => requesting.publish.sendRequest(sessionOf(id))).toSet, Set(().success))
        assertEquals(asked.map(id => requesting.requestReply.sendRequest(sessionOf(id))).toSet, Set(().success))
        awaitUntil("every request is reported", 60.seconds)(requesting.next.sessions.size == 2 * Requests)

        assertEquals(run.responses("publish").map(_.status), Vector.fill[Status](Requests)(OK))
        assertEquals(run.responses("ask").map(_.status), Vector.fill[Status](Requests)(OK))
        val read = published(run.bootstrap, run.requestTopic).map { case (key, value) =>
          serde.deserializer().deserialize(run.requestTopic, key) -> serde.deserializer().deserialize(run.requestTopic, value)
        }
        assertEquals(read.size, 2 * Requests)
        assertEquals(read.toSet, (publishedIds ++ asked).map(id => keyOf(id) -> valueOf(id)).toSet)
      }
    }
  }

  test("a generated class is sent and read with the serde of the factory, which registers nothing") {
    TrustedAvroClasses.generated
    withContainers { kafka =>
      withRun(kafka, "generated") { run =>
        register(s"${run.requestTopic}-value", Order.getClassSchema)
        val registered          = subjects
        val serde               = Predef.avroSerde[Order](url)
        val key                 = "#{id}".el[String]
        val value               = ((session: Session) => new Order(session("id").as[String]).success): Expression[Order]
        val askedId: KafkaCheck = {
          import org.galaxio.gatling.kafka.Predef._
          avroBody[Order](serde).find.transform(_.getId).is("ask".el[String])
        }
        val requesting          =
          new Requesting(run, run.requestTopic, key -> Serdes.String(), value -> serde, checks = List(askedId))

        assertEquals(requesting.publish.sendRequest(sessionOf("publish")), ().success)
        assertEquals(requesting.requestReply.sendRequest(sessionOf("ask")), ().success)
        awaitUntil("both requests are reported", 30.seconds)(requesting.next.sessions.size == 2)

        assertEquals(run.responses("ask").map(_.status), Vector[Status](OK))
        val read = published(run.bootstrap, run.requestTopic).map { case (_, bytes) =>
          serde.deserializer().deserialize(run.requestTopic, bytes).getId
        }
        assertEquals(read.toSet, Set("publish", "ask"))

        intercept[SerializationException](serde.serializer().serialize(s"${run.requestTopic}-unknown", new Order("x")))
        assertEquals(subjects, registered)
      }
    }
  }

  test("a string key with an Avro value is published") {
    withContainers { kafka =>
      withRun(kafka, "string-key") { run =>
        register(s"${run.requestTopic}-value", valueSchema)
        val serde      = registrySerde()
        val key        = "#{id}".el[String]
        val requesting = new Requesting(run, run.requestTopic, key -> Serdes.String(), avroValue -> serde)

        assertEquals(requesting.publish.sendRequest(sessionOf("one")), ().success)
        awaitUntil("the publish is reported", 30.seconds)(requesting.next.sessions.nonEmpty)

        val read = published(run.bootstrap, run.requestTopic).map { case (key, value) =>
          new String(key) -> serde.deserializer().deserialize(run.requestTopic, value)
        }
        assertEquals(read, Vector("one" -> valueOf("one")))
      }
    }
  }

  test("a key schema registered under the value subject alone refuses the request") {
    withContainers { kafka =>
      withRun(kafka, "value-only") { run =>
        register(s"${run.requestTopic}-value", keySchema)
        val text       = ((_: Session) => "body".success): Expression[String]
        val requesting = new Requesting(run, run.requestTopic, avroKey -> registrySerde(), text -> Serdes.String())
        val eventLoop  = new DefaultEventLoop
        try {
          requesting.publish ! Session("scenario", 1L, eventLoop).set("id", "one")
          awaitUntil("the virtual user is advanced", 30.seconds)(requesting.next.sessions.nonEmpty)
          eventLoop.submit((() => ()): Runnable).get(30, TimeUnit.SECONDS)

          assertEquals(published(run.bootstrap, run.requestTopic).size, 0)
          assertEquals(run.statsEngine.crashes.get().map(_.requestName), Vector("publish"))
          val error = run.statsEngine.crashes.get().head.error
          assert(error.contains(s"Subject '${run.requestTopic}-key' not found"), error)
          assertEquals(requesting.next.sessions.map(_.isFailed), Vector(true))
        } finally eventLoop.shutdownGracefully(0, 5, TimeUnit.SECONDS): Unit
      }
    }
  }

  test("a schema the registry does not know refuses the request and is not registered") {
    withContainers { kafka =>
      withRun(kafka, "unknown") { run =>
        val before      = subjects
        val serde       = registrySerde()
        val key         = "#{id}".el[String]
        val avroKeyed   = new Requesting(run, run.requestTopic, avroKey -> serde, avroValue -> serde)
        val stringKeyed = new Requesting(run, run.requestTopic, key -> Serdes.String(), avroValue -> serde)

        for (requesting <- Seq(avroKeyed, stringKeyed))
          requesting.publish.sendRequest(sessionOf("one")) match {
            case Failure(message) => assert(message.contains("not found"), message)
            case other            => fail(s"expected a refusal, got $other")
          }
        assertEquals(published(run.bootstrap, run.requestTopic).size, 0)
        assertEquals(subjects, before)
      }
    }
  }

  test("registry addresses may be separated by a comma and spaces") {
    withContainers { kafka =>
      withRun(kafka, "spaced") { run =>
        register(s"${run.requestTopic}-value", valueSchema)
        val key        = "#{id}".el[String]
        val serde      = registrySerde(s" $url , $url ,")
        val requesting = new Requesting(run, run.requestTopic, key -> Serdes.String(), avroValue -> serde)

        assertEquals(requesting.publish.sendRequest(sessionOf("one")), ().success)
        awaitUntil("the publish is reported", 30.seconds)(requesting.next.sessions.nonEmpty)
        assertEquals(published(run.bootstrap, run.requestTopic).size, 1)
      }
    }
  }
}
