package org.galaxio.gatling.kafka.request

import org.apache.kafka.common.serialization.Serde

/** The serdes of the Scala primitives, which reuse the Java boxed ones. */
class ScalaPrimitiveSerdesSpec extends munit.FunSuite with KafkaSerdesImplicits {

  private def roundTrip[T](value: T)(implicit serde: Serde[T]): T =
    serde.deserializer().deserialize("topic", serde.serializer().serialize("topic", value))

  test("Long, Int, Short, Float and Double survive a round trip") {
    assertEquals(roundTrip(Long.MaxValue), Long.MaxValue)
    assertEquals(roundTrip(Int.MinValue), Int.MinValue)
    assertEquals(roundTrip(Short.MaxValue), Short.MaxValue)
    assertEquals(roundTrip(1.5f), 1.5f)
    assertEquals(roundTrip(2.5d), 2.5d)
  }
}
