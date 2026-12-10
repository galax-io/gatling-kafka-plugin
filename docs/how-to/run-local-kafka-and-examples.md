# How to run the local Kafka stand and example projects

Start the repository's Docker Compose stack, publish the plugin locally, and run the Scala, Java, and Kotlin example projects.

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
