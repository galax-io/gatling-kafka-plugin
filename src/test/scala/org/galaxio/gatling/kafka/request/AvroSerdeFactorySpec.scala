package org.galaxio.gatling.kafka.request

import org.apache.avro.generic.{GenericData, GenericRecord, IndexedRecord}
import org.apache.avro.{Schema, SchemaBuilder}
import org.apache.kafka.common.errors.SerializationException
import org.apache.kafka.common.serialization.Serde
import org.galaxio.gatling.kafka.Ingredient
import org.galaxio.gatling.kafka.Predef._
import org.galaxio.gatling.kafka.avro4s._
import org.galaxio.gatling.kafka.javaapi.{KafkaDsl => JavaDsl}
import org.galaxio.gatling.kafka.request.generated.Order

import scala.annotation.nowarn

/** What the serde built from a registry address reads, writes and asks the registry for. */
@nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
class AvroSerdeFactorySpec extends munit.FunSuite {

  override def beforeAll(): Unit = TrustedAvroClasses.generated

  private val itemSchema: Schema = SchemaBuilder.record("Item").fields().requiredString("name").endRecord()

  private def item(name: String): GenericRecord = {
    val record = new GenericData.Record(itemSchema)
    record.put("name", name)
    record
  }

  private def roundTrip[T](serde: Serde[T], value: T): T =
    serde.deserializer().deserialize("orders", serde.serializer().serialize("orders", value))

  private def registrations(registry: SchemaRegistryStub): Vector[String] =
    registry.requests.filter(request => request.startsWith("POST") && request.endsWith("/versions"))

  test("a generic record is written and read, and nothing is registered") {
    SchemaRegistryStub.using(Seq(itemSchema)) { registry =>
      assertEquals(roundTrip(avroSerde[GenericRecord](registry.url), item("cheese")), item("cheese"))
      assertEquals(registrations(registry), Vector.empty[String])
    }
  }

  test("a generated class is read back as itself") {
    SchemaRegistryStub.using(Seq(Order.getClassSchema)) { registry =>
      assertEquals(roundTrip(avroSerde[Order](registry.url), new Order("42")).getId, "42")
    }
  }

  test("a schema the registry does not know is refused, not registered") {
    SchemaRegistryStub.using(Seq(itemSchema), knows = _ => false) { registry =>
      val serde = avroSerde[GenericRecord](registry.url)

      intercept[SerializationException](serde.serializer().serialize("orders", item("cheese")))
      assertEquals(registrations(registry), Vector.empty[String])
    }
  }

  test("the Java facade reads the class it was given") {
    SchemaRegistryStub.using(Seq(Order.getClassSchema)) { registry =>
      assertEquals(roundTrip(JavaDsl.avroSerde(registry.url, classOf[Order]), new Order("7")).getId, "7")
    }
  }

  test("a registry serde and an avro4s serde serve one scope") {
    SchemaRegistryStub.using(Seq(Order.getClassSchema)) { registry =>
      implicit val orders: Serde[Order] = avroSerde[Order](registry.url)
      val cheese                        = Ingredient("cheese", 70)

      assert(implicitly[Serde[Order]] eq orders)
      assertEquals(roundTrip(implicitly[Serde[Ingredient]], cheese), cheese)
    }
  }

  test("a type that is not a record is refused by the compiler, which the serde could not read") {
    val errors = compileErrors(
      """org.galaxio.gatling.kafka.Predef.avroSerde[org.apache.avro.generic.GenericData.EnumSymbol]("http://localhost:9094")""",
    )

    assert(errors.contains("IndexedRecord"), errors)
  }

  test("the Java facade takes record classes only") {
    val factory = classOf[JavaDsl].getMethod("avroSerde", classOf[String], classOf[Class[_]])

    assertEquals(
      factory.getTypeParameters.toList.flatMap(_.getBounds.toList),
      List[java.lang.reflect.Type](classOf[IndexedRecord]),
    )
  }

  test("the implicit serde of a generic record is still the one to configure by hand") {
    assert(implicitly[Serde[GenericRecord]] eq avroSerde)
  }
}
