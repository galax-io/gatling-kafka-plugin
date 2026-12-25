package org.galaxio.gatling.kafka.request

import com.fasterxml.jackson.databind.ObjectMapper
import com.sun.net.httpserver.{HttpExchange, HttpServer}
import org.apache.avro.Schema

import java.net.InetSocketAddress
import java.util.concurrent.atomic.AtomicReference

/** A local HTTP server that answers schema lookups the way Schema Registry does and keeps every request it was sent.
  *
  * For what a serde asks the registry. Whether a real registry accepts the question is `SchemaRegistrySpec`'s subject.
  *
  * @param schemas
  *   schemas the registry holds; the id of a schema is its position, counted from one
  * @param knows
  *   the subjects that hold them
  */
private[kafka] final class SchemaRegistryStub private (schemas: Vector[Schema], knows: String => Boolean) {
  private val json   = new ObjectMapper
  private val asked  = new AtomicReference(Vector.empty[String])
  private val server = HttpServer.create(new InetSocketAddress("localhost", 0), 0)
  server.createContext("/", exchange => answer(exchange))

  def url: String = s"http://localhost:${server.getAddress.getPort}"

  /** Method and path of every request so far. */
  def requests: Vector[String] = asked.get()

  private def answer(exchange: HttpExchange): Unit = {
    val body           = exchange.getRequestBody.readAllBytes()
    val path           = exchange.getRequestURI.getPath
    asked.updateAndGet(_ :+ s"${exchange.getRequestMethod} $path")
    val (status, text) = path.split('/').toList.filter(_.nonEmpty) match {
      case "schemas" :: "ids" :: id :: _                => 200 -> described(id.toInt)
      case "subjects" :: subject :: _ if knows(subject) =>
        200 -> described(schemas.indexOf(new Schema.Parser().parse(json.readTree(body).get("schema").asText())) + 1)
      case _                                            => 404 -> """{"error_code":40401,"message":"Subject not found."}"""
    }
    exchange.getResponseHeaders.add("Content-Type", "application/vnd.schemaregistry.v1+json")
    exchange.sendResponseHeaders(status, text.getBytes.length.toLong)
    exchange.getResponseBody.write(text.getBytes)
    exchange.close()
  }

  private def described(id: Int): String =
    json
      .createObjectNode()
      .put("subject", "any")
      .put("version", 1)
      .put("id", id)
      .put("schema", schemas(id - 1).toString)
      .toString
}

private[kafka] object SchemaRegistryStub {
  def using[A](schemas: Seq[Schema], knows: String => Boolean = _ => true)(body: SchemaRegistryStub => A): A = {
    val stub = new SchemaRegistryStub(schemas.toVector, knows)
    stub.server.start()
    try body(stub)
    finally stub.server.stop(0)
  }
}
