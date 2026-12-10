# Tutorials

Start here if you are running `gatling-kafka-plugin` for the first time. Each tutorial follows a single end-to-end path against the repository's local Docker Compose Kafka stand (`docker-compose.kafka.yml`) and verifies the outcome with Gatling assertions.

## Produce-only simulations by language

Choose the lesson matching your build tool and JVM language to send keyed and keyless Kafka records from a local simulation:

- [Your First Kafka Simulation in Scala](first-kafka-simulation-scala.md) — run `ProducerSimulation` with sbt.
- [Your First Kafka Simulation in Java](first-kafka-simulation-java.md) — run `ProducerSimulation` with Maven.
- [Your First Kafka Simulation in Kotlin](first-kafka-simulation-kotlin.md) — run `ProducerSimulation` with Gradle.

## Request-reply simulations

Once you have run a produce-only simulation, follow the request-reply lesson to correlate replies and assert on JSON payloads:

- [Your First Request-Reply Simulation](first-request-reply-simulation.md) — run `BasicSimulation` in Scala with key correlation and `jsonPath` checks.
