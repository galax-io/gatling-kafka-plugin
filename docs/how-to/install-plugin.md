# How to install gatling-kafka-plugin in your build

Add `gatling-kafka-plugin` to an sbt, Gradle, or Maven Gatling project, and optionally enable `avro4s` or Confluent Schema Registry support.

## Add the plugin dependency

Choose the snippet for your build tool. Plain serialization, request-reply, and standard Gatling checks resolve directly from Maven Central.

### sbt (Scala)

```scala
libraryDependencies += "org.galaxio" %% "gatling-kafka-plugin" % "<version>" % Test
```

### Gradle Kotlin DSL (Java / Kotlin)

```kotlin
dependencies {
    gatling("org.galaxio:gatling-kafka-plugin_2.13:<version>")
}
```

If you use Gradle with `io.gatling.gradle` `3.13.5.4`, pin the Gradle wrapper to `8.12` (see [Compatibility & Versions](../reference/configuration-and-runtime.md#compatibility--versions)).

### Maven (Java)

```xml
<dependency>
  <groupId>org.galaxio</groupId>
  <artifactId>gatling-kafka-plugin_2.13</artifactId>
  <version>${version}</version>
  <scope>test</scope>
</dependency>
```

## Optional: add `avro4s` for Scala case classes

If you serialize Scala case classes without Confluent Schema Registry, add `avro4s-core` from Maven Central:

```scala
libraryDependencies += "com.sksamuel.avro4s" %% "avro4s-core" % "4.1.2" % Test
```

## Optional: add Confluent Schema Registry artifacts

If your simulation uses Schema Registry-backed Avro (`Predef.avroSerde`, `Predef.serdeClass`, `KafkaDsl.avroSerde`, `KafkaDsl.avro`, or `KafkaDsl.avroBody()`), add the Confluent repository and both `provided` artifacts while excluding `org.apache.kafka:kafka-clients`. `KafkaDsl.avroBody(serde)` needs only what your serde needs.

### sbt

```scala
resolvers += "Confluent" at "https://packages.confluent.io/maven/"

libraryDependencies ++= Seq(
  "io.confluent" % "kafka-avro-serializer"    % "7.9.11" % Test,
  "io.confluent" % "kafka-streams-avro-serde" % "7.9.11" % Test,
).map(_.exclude("org.apache.kafka", "kafka-clients"))
```

### Gradle Kotlin DSL

```kotlin
repositories {
    mavenCentral()
    maven("https://packages.confluent.io/maven/")
}

dependencies {
    gatling("io.confluent:kafka-avro-serializer:7.9.11") {
        exclude(group = "org.apache.kafka", module = "kafka-clients")
    }
    gatling("io.confluent:kafka-streams-avro-serde:7.9.11") {
        exclude(group = "org.apache.kafka", module = "kafka-clients")
    }
}
```

### Maven

```xml
<repositories>
  <repository>
    <id>confluent</id>
    <url>https://packages.confluent.io/maven/</url>
  </repository>
</repositories>

<dependencies>
  <dependency>
    <groupId>io.confluent</groupId>
    <artifactId>kafka-avro-serializer</artifactId>
    <version>7.9.11</version>
    <scope>test</scope>
    <exclusions>
      <exclusion>
        <groupId>org.apache.kafka</groupId>
        <artifactId>kafka-clients</artifactId>
      </exclusion>
    </exclusions>
  </dependency>
  <dependency>
    <groupId>io.confluent</groupId>
    <artifactId>kafka-streams-avro-serde</artifactId>
    <version>7.9.11</version>
    <scope>test</scope>
    <exclusions>
      <exclusion>
        <groupId>org.apache.kafka</groupId>
        <artifactId>kafka-clients</artifactId>
      </exclusion>
    </exclusions>
  </dependency>
</dependencies>
```

For the full dependency matrix and why the `kafka-clients` exclusion is enforced, see [Configuration, Runtime & Compatibility Reference](../reference/configuration-and-runtime.md) and [Optional Schema Registry Classpath](../explanation/optional-schema-registry-classpath.md).
