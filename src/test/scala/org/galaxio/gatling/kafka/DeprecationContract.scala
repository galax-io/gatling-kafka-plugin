package org.galaxio.gatling.kafka

import java.nio.file.{FileSystems, Files, Path, Paths}
import scala.jdk.CollectionConverters._
import scala.util.Using

/** What the 2.x line says about the API that 3.0.0 replaces. The texts are published with the library, so tests compare them
  * word for word.
  */
object DeprecationContract {

  val Since = "2.3.0"

  val Protocol: String  =
    "Will be replaced in gatling-kafka-plugin 3.0.0 by kafka.brokers(...), .security(...), .schemaRegistry(...) and new " +
      "correlation and reply deadline settings. See the Migration Guide."
  val Request: String   =
    "Will be replaced in gatling-kafka-plugin 3.0.0 by kafka(\"...\").produce(...), .call(...), .expect(...) and " +
      "kafka.mark(...). See the Migration Guide."
  val Codec: String     =
    "Will be replaced in gatling-kafka-plugin 3.0.0 by Codec.* and new reply checks. See the Migration Guide."
  val Transport: String =
    "Internal transport layer; will be replaced in gatling-kafka-plugin 3.0.0 by ProducerDispatch and TopicIntake."

  val JavaFacade: String   =
    "Will be replaced in gatling-kafka-plugin 3.0.0 by the new immutable javaapi.KafkaDsl, Codec and reply checks."
  val JavaSameName: String =
    "The class keeps its name in gatling-kafka-plugin 3.0.0, but its methods will be replaced by a new immutable API."
  val JavaMethod: String   = "Will be replaced in gatling-kafka-plugin 3.0.0 by a new immutable API."

  /** Names of the compiled top-level types of `packageName` and the packages below it, read from the plugin's own class
    * directory or jar, so that a type added later is seen without being listed anywhere.
    */
  def topLevelTypes(packageName: String): Seq[String] = {
    val location = Paths.get(Predef.getClass.getProtectionDomain.getCodeSource.getLocation.toURI)

    def typesUnder(root: Path): Seq[String] =
      Using.resource(Files.walk(root.resolve(packageName.replace('.', '/')))) { paths =>
        paths.iterator.asScala
          .map(root.relativize(_).toString)
          .filter(name => name.endsWith(".class") && !name.contains('$'))
          .map(_.stripSuffix(".class").replace('/', '.'))
          .toSeq
          .sorted
      }

    if (Files.isDirectory(location)) typesUnder(location)
    else Using.resource(FileSystems.newFileSystem(location))(jar => typesUnder(jar.getPath("/")))
  }
}
