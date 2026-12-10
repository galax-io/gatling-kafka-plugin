# How to run the local Kafka stand and example projects

Start the repository's Docker Compose stack, publish the plugin locally, and run the Scala, Java, and Kotlin example projects or repository verification checks.

## Start and stop the local Kafka stand

Start Zookeeper, Kafka (`localhost:9093`), Schema Registry (`http://localhost:9094`), and the `topic-init` container:

```bash
docker compose -f docker-compose.kafka.yml up -d
```

Stop the stack when finished:

```bash
docker compose -f docker-compose.kafka.yml down
```

## Run the Scala, Java, and Kotlin example projects

Each directory under `examples/` is an independent consumer project using the published plugin artifact.

1. Publish the plugin to your local Maven repository (`~/.m2`) under the snapshot sentinel version:

   ```bash
   sbt 'set ThisBuild / version := "0.0.0-EXAMPLES-SNAPSHOT"' publishM2
   ```

2. Run one or all of the example projects against the running Docker Compose stand:

   ```bash
   (cd examples/scala  && sbt "Gatling / test")        # 5 Scala simulations
   mvn -f examples/java/pom.xml verify                 # 4 Java simulations
   (cd examples/kotlin && ./gradlew gatlingRun --all)  # 4 Kotlin simulations
   ```

Do not try to run the Java or Kotlin examples from the root `sbt` build; Gatling's sbt plugin only supports Scala simulations.

## Run repository tests and formatting gates

Enable the shared pre-commit hook once per clone:

```bash
./scripts/install-hooks.sh
```

Run checks manually:

- **Compile, format checks, and Testcontainers unit/integration tests** (no Compose stack needed, requires Docker for Testcontainers):

  ```bash
  sbt scalafmtCheckAll scalafmtSbtCheck javafmtCheckAll compile test
  ```

- **Check example coverage and topic contract** (no broker needed):

  ```bash
  sbt "Test / runMain org.galaxio.gatling.kafka.examples.ExampleCoverageCheck"
  ```

- **Run the plugin's own Gatling test simulations** (requires the Docker Compose stack):

  ```bash
  sbt "Gatling / test"
  ```

- **Format source files before pushing**:

  ```bash
  sbt scalafmtAll scalafmtSbt javafmtAll
  (cd examples/scala && sbt scalafmtAll scalafmtSbt)
  mvn -f examples/java/pom.xml spotless:apply
  (cd examples/kotlin && ./gradlew spotlessApply)
  ```
