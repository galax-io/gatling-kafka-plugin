import sbt.*

object Dependencies {
  private object Versions {
    // Apache release, not Confluent's `-ce`/`-ccs` rebuild: those are published only to
    // packages.confluent.io, and the published POM cannot carry a resolver. Confluent Platform 7.9.x
    // is built from Apache Kafka 3.9.x, so this is the equivalent line rather than an upgrade, and it
    // matches the confluentinc/cp-kafka:7.9.5 brokers the test suites run against. The plugin uses
    // only core client API (clients.consumer, clients.producer, common.header, common.serialization,
    // TopicPartition, WakeupException), so nothing here depends on the vendor build.
    val kafka          = "3.9.2"
    val gatling        = "3.13.5"
    val avro4s         = "4.1.2"
    val avro           = "1.12.2"
    val kafkaAvroSerde = "7.9.11"
    val testcontainers = "0.44.1"
    val jackson        = "2.22.3"
    val lz4            = "1.11.4"
    val snappy         = "1.1.10.9"
  }

  lazy val gatling: Seq[ModuleID] = Seq(
    "io.gatling" % "gatling-core"      % Versions.gatling % "provided",
    "io.gatling" % "gatling-core-java" % Versions.gatling % "provided",
  )

  lazy val gatlingTest: Seq[ModuleID] = Seq(
    "io.gatling.highcharts" % "gatling-charts-highcharts" % Versions.gatling % "it,test",
    "io.gatling"            % "gatling-test-framework"    % Versions.gatling % "it,test",
    "org.scalameta"        %% "munit"                     % "1.3.6"          % Test,
  )

  lazy val kafka: Seq[ModuleID] = Seq(
    ("org.apache.kafka" % "kafka-clients" % Versions.kafka)
      .exclude("org.slf4j", "slf4j-api"),
  )

  /** Libraries that kafka-clients and avro bring in at versions with known vulnerabilities, declared here at the fixed ones.
    *
    * They are dependencies rather than `dependencyOverrides` because an override is not written to the published POM, so it
    * would fix this build and leave consumers on the vulnerable versions. Drop an entry once the library that brings it in asks
    * for a fixed version itself.
    */
  lazy val patchedTransitives: Seq[ModuleID] = Seq(
    "com.fasterxml.jackson.core" % "jackson-core"     % Versions.jackson,
    "com.fasterxml.jackson.core" % "jackson-databind" % Versions.jackson,
    "at.yawk.lz4"                % "lz4-java"         % Versions.lz4    % Runtime,
    "org.xerial.snappy"          % "snappy-java"      % Versions.snappy % Runtime,
  )

  // The Confluent Avro artifacts drag in kafka-schema-registry-client, which depends on the
  // vendor-rebuilt kafka-clients. Left alone, sbt picks the higher version and evicts the Apache one:
  // the build would compile and test against 7.9.x-ccs while publishing a POM that declares 3.9.2, so
  // a green suite would say nothing about the artifact consumers actually run. Pin what we ship.
  //
  // Only kafka-clients needs pinning. The kafka-streams and kafka-streams-scala pins that used to sit
  // here guarded a coordinate this build no longer declares: with the Kafka Streams surface gone in
  // 2.0.0, Confluent's rebuild of those artifacts has nothing to evict, and it cannot reach a consumer
  // either — it arrives only through `provided` Avro artifacts, which are excluded from the runtime
  // configuration `checkPublishedPom` asserts over.
  lazy val kafkaOverrides: Seq[ModuleID] = Seq(
    "org.apache.kafka" % "kafka-clients" % Versions.kafka,
  )

  lazy val avro4s: ModuleID = "com.sksamuel.avro4s" %% "avro4s-core" % Versions.avro4s % "provided"

  lazy val avroCore: ModuleID        = "org.apache.avro" % "avro"                     % Versions.avro
  // `provided`, matching avro4s above: neither artifact is published to Maven Central, and the released
  // POM carries no resolver, so inheriting them makes the plugin unresolvable for anyone building
  // against Maven Central alone. Consumers who want Schema-Registry-backed Avro declare them together
  // with the Confluent resolver — see the Avro Support section of README.md.
  // The hand-managed `.exclude("org.apache.kafka", "kafka-streams-scala")` that used to sit here existed
  // only to stop Confluent's rebuild of kafka-streams-scala colliding with the one declared above.
  // `dependencyOverrides` now pins that coordinate for the whole build, so the exclusion had nothing
  // left to prevent — verified with `sbt evicted`.
  lazy val avroSerdes: ModuleID      = "io.confluent"    % "kafka-streams-avro-serde" % Versions.kafkaAvroSerde % "provided"
  lazy val avroSerializers: ModuleID = "io.confluent"    % "kafka-avro-serializer"    % Versions.kafkaAvroSerde % "provided"

  lazy val testcontainers: Seq[ModuleID] = Seq(
    "com.dimafeng" %% "testcontainers-scala-munit" % Versions.testcontainers % Test,
    "com.dimafeng" %% "testcontainers-scala-kafka" % Versions.testcontainers % Test,
  )

}
