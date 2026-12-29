package org.galaxio.gatling.kafka.request

import org.apache.avro.generic.{GenericData, GenericRecord}
import org.apache.avro.{Schema, SchemaBuilder}

import java.util.concurrent.{Callable, Executors}
import scala.annotation.nowarn
import scala.jdk.CollectionConverters._

/** What `schemaRegistrySerde` hands out, and what it asks the registry for. No Kafka is involved. */
@nowarn("cat=deprecation&origin=org\\.galaxio\\.gatling\\.kafka\\..*")
class ConfluentSerdesSpec extends munit.FunSuite {

  private val Threads          = 16
  private val RecordsPerThread = 500

  private val schemas: Vector[Schema] =
    (1 to 4).toVector.map(n => SchemaBuilder.record(s"Order$n").fields().requiredString("id").requiredLong("n").endRecord())

  private def order(schema: Schema, id: String, n: Long): GenericRecord = {
    val record = new GenericData.Record(schema)
    record.put("id", id)
    record.put("n", n)
    record
  }

  test("every call for the serializer returns the same one") {
    SchemaRegistryStub.using(schemas) { registry =>
      val serde = ConfluentSerdes.schemaRegistrySerde[GenericRecord](registry.url)
      assert(serde.serializer() eq serde.serializer())
    }
  }

  test("every call for the key serializer returns the same one, apart from the one for values") {
    SchemaRegistryStub.using(schemas) { registry =>
      ConfluentSerdes.schemaRegistrySerde[GenericRecord](registry.url) match {
        case serde: KeyAwareSerde[GenericRecord] =>
          assert(serde.keySerializer() eq serde.keySerializer())
          assert(serde.keySerializer() ne serde.serializer())
        case other                               => fail(s"not a key-aware serde: $other")
      }
    }
  }

  test("every call for the deserializer returns the same one") {
    SchemaRegistryStub.using(schemas) { registry =>
      val serde = ConfluentSerdes.schemaRegistrySerde[GenericRecord](registry.url)
      assert(serde.deserializer() eq serde.deserializer())
    }
  }

  test("addresses may have spaces around them and empty parts between them") {
    SchemaRegistryStub.using(schemas) { registry =>
      val serde = ConfluentSerdes.schemaRegistrySerde[GenericRecord](s" ${registry.url} , ,${registry.url} ,")
      val sent  = order(schemas.head, "spaced", 1L)
      assertEquals(serde.deserializer().deserialize("orders", serde.serializer().serialize("orders", sent)), sent)
    }
  }

  test("one serde shared by many threads creates its parts once and corrupts no record") {
    SchemaRegistryStub.using(schemas) { registry =>
      val serde   = ConfluentSerdes.schemaRegistrySerde[GenericRecord](registry.url)
      val threads = Executors.newFixedThreadPool(Threads)
      try {
        val work    = (0 until Threads).map { thread =>
          new Callable[(Set[Int], Int)] {
            override def call(): (Set[Int], Int) = {
              val outcomes = (0 until RecordsPerThread).map { n =>
                val sent         = order(schemas((thread + n) % schemas.size), s"$thread-$n", n.toLong)
                val serializer   = serde.serializer()
                val deserializer = serde.deserializer()
                val parts        = Set(System.identityHashCode(serializer), System.identityHashCode(deserializer))
                parts -> (deserializer.deserialize("orders", serializer.serialize("orders", sent)) == sent)
              }
              (outcomes.flatMap(_._1).toSet, outcomes.count(_._2))
            }
          }
        }
        val results = threads.invokeAll(work.asJava).asScala.map(_.get()).toVector
        assertEquals(results.map(_._2).sum, Threads * RecordsPerThread)
        assertEquals(results.flatMap(_._1).toSet.size, 2)
      } finally threads.shutdownNow(): Unit
    }
  }
}
