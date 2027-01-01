package org.galaxio.gatling.kafka.request

import org.apache.avro.util.ClassSecurityValidator
import org.galaxio.gatling.kafka.request.generated.Order

/** Avro refuses a generated class until the test JVM trusts it, which the author of a simulation does with the
  * `org.apache.avro.SERIALIZABLE_PACKAGES` system property. Suites share the JVM, so the trust is added once and stays.
  */
private[kafka] object TrustedAvroClasses {
  lazy val generated: Unit = ClassSecurityValidator.setGlobal(
    ClassSecurityValidator.composite(
      ClassSecurityValidator.getGlobal,
      ClassSecurityValidator.builder().add(classOf[Order]).build(),
    ),
  )
}
