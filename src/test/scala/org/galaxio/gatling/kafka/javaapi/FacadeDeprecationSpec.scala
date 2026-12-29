package org.galaxio.gatling.kafka.javaapi

import org.galaxio.gatling.kafka.DeprecationContract

import java.io.File
import java.lang.reflect.Modifier
import java.net.{URI, URLClassLoader}
import java.nio.file.{Files, Path, Paths}
import javax.tools.{Diagnostic, DiagnosticCollector, JavaFileObject, SimpleJavaFileObject, ToolProvider}
import scala.jdk.CollectionConverters._

/** The 2.x Java facade is replaced as a whole in 3.0.0: every public type of it says so, to javac and in its documentation.
  * `KafkaDsl` says it to javac on its methods, so that a static import of them can be suppressed where it is used.
  */
final class FacadeDeprecationSpec extends munit.FunSuite {

  private val Root          = "org.galaxio.gatling.kafka.javaapi"
  private val facade        = DeprecationContract.topLevelTypes(Root)
  private val Dsl           = s"$Root.KafkaDsl"
  private val keepTheirName = Set(Dsl, s"$Root.protocol.KafkaProtocolBuilder")

  private def marked(mark: java.lang.Deprecated): Boolean =
    Option(mark).exists(m => m.forRemoval && m.since == DeprecationContract.Since)

  private def dslMethods =
    Class.forName(Dsl).getDeclaredMethods.toSeq.filter(m => Modifier.isPublic(m.getModifiers) && !m.isSynthetic)

  private val temporaryDirectory = FunFixture[Path](
    setup = _ => Files.createTempDirectory("facade-deprecation"),
    teardown = { directory =>
      directory.toFile.listFiles.foreach(_.delete())
      directory.toFile.delete()
    },
  )

  private def sourceOf(typeName: String): String = {
    val path = typeName.replace('.', '/')
    Seq("java", "scala")
      .map(extension => Paths.get(s"src/main/java/$path.$extension"))
      .find(Files.exists(_))
      .fold(fail(s"no source of $typeName"))(Files.readString)
  }

  /** The text of a source file with the line breaks, margins and ends of its documentation comments removed. */
  private def unwrapped(source: String): String = source.replace("*/", "").replaceAll("""\s*\n\s*\*?\s*""", " ")

  /** Read from the class loaders sbt sets up, and from the JVM itself for a runner that forks. */
  private def testClasspath: String =
    Iterator
      .iterate(getClass.getClassLoader)(_.getParent)
      .takeWhile(_ != null)
      .collect { case loader: URLClassLoader => loader.getURLs.toSeq }
      .flatten
      .map(url => new File(url.toURI).getPath)
      .concat(System.getProperty("java.class.path").split(File.pathSeparator))
      .distinct
      .mkString(File.pathSeparator)

  /** Compiles one class with the default flags of javac and returns what javac reported. */
  private def compile(className: String, code: String, output: Path): (Boolean, Seq[Diagnostic[_ <: JavaFileObject]]) = {
    val source      = new SimpleJavaFileObject(URI.create(s"string:///$className.java"), JavaFileObject.Kind.SOURCE) {
      override def getCharContent(ignoreEncodingErrors: Boolean): CharSequence = code
    }
    val diagnostics = new DiagnosticCollector[JavaFileObject]
    val options     = Seq("-classpath", testClasspath, "-d", output.toString).asJava
    val succeeded   =
      ToolProvider.getSystemJavaCompiler.getTask(null, null, diagnostics, options, null, Seq(source).asJava).call()

    (succeeded, diagnostics.getDiagnostics.asScala.toSeq)
  }

  test("every type of the Java facade but KafkaDsl is deprecated for removal") {
    val unmarked = facade
      .filterNot(_ == Dsl)
      .filterNot(name => marked(Class.forName(name).getAnnotation(classOf[java.lang.Deprecated])))

    assert(facade.size >= 17, s"only ${facade.size} types found: $facade")
    assertEquals(unmarked, Seq.empty[String])
  }

  test("every public method of KafkaDsl is deprecated for removal, the class is not") {
    val unmarked = dslMethods.filterNot(m => marked(m.getAnnotation(classOf[java.lang.Deprecated]))).map(_.toString)

    assert(dslMethods.size >= 26, s"only ${dslMethods.size} methods found")
    assertEquals(unmarked, Seq.empty[String])
    assertEquals(Option(Class.forName(Dsl).getAnnotation(classOf[java.lang.Deprecated])), None)
  }

  test("every type of the Java facade documents what happens to it in 3.0.0") {
    val undocumented = facade.filterNot(_ == Dsl).filterNot { name =>
      val text = if (keepTheirName(name)) DeprecationContract.JavaSameName else DeprecationContract.JavaFacade
      unwrapped(sourceOf(name)).contains(s"@deprecated $text @Deprecated(")
    }

    assertEquals(undocumented, Seq.empty[String])
  }

  test("KafkaDsl documents what happens to it and to each of its methods") {
    val source = unwrapped(sourceOf(Dsl))

    assert(source.contains(DeprecationContract.JavaSameName), "the class does not say what happens to it")
    val note = s"@deprecated ${DeprecationContract.JavaMethod} @Deprecated("
    assertEquals(source.sliding(note.length).count(_ == note), dslMethods.size)
  }

  temporaryDirectory.test("javac warns a simulation that imports KafkaDsl, with no flags set") { output =>
    val (succeeded, diagnostics) = compile(
      "ProduceSimulation",
      """import static io.gatling.javaapi.core.CoreDsl.*;
        |import static org.galaxio.gatling.kafka.javaapi.KafkaDsl.*;
        |
        |import io.gatling.javaapi.core.Simulation;
        |import java.util.Map;
        |
        |public class ProduceSimulation extends Simulation {
        |  {
        |    setUp(scenario("s").exec(kafka("r").topic("t").send("k", "v")).injectOpen(atOnceUsers(1)))
        |        .protocols(kafka().properties(Map.of("bootstrap.servers", "localhost:9092")));
        |  }
        |}
        |""".stripMargin,
      output,
    )
    val removals                 = diagnostics.filter(_.getCode == "compiler.warn.has.been.deprecated.for.removal")

    assert(succeeded, diagnostics.mkString("\n"))
    assert(removals.exists(_.getMessage(null).contains("KafkaDsl")), s"javac reported: ${diagnostics.mkString("\n")}")
  }

  temporaryDirectory.test("@SuppressWarnings on the class silences a static import of KafkaDsl") { output =>
    val (succeeded, diagnostics) = compile(
      "SuppressedSimulation",
      """import static org.galaxio.gatling.kafka.javaapi.KafkaDsl.*;
        |
        |@SuppressWarnings("removal")
        |public class SuppressedSimulation {
        |  Object request = kafka("r").topic("t").send("k", "v");
        |}
        |""".stripMargin,
      output,
    )
    val removals                 = diagnostics.filter(_.getCode == "compiler.warn.has.been.deprecated.for.removal")

    assert(succeeded, diagnostics.mkString("\n"))
    assertEquals(removals.map(_.getMessage(null)), Seq.empty[String])
  }
}
