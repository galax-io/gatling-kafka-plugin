resolvers ++= Seq(
  // need for load sbt-schema-registry-plugin dependencies
  "Confluent" at "https://packages.confluent.io/maven/",
)

addSbtPlugin("com.github.sbt" % "sbt-ci-release"             % "1.12.1")
addSbtPlugin("com.github.sbt" % "sbt-git"                    % "2.2.0")
addSbtPlugin("com.github.sbt" % "sbt-java-formatter"         % "0.14.0")
addSbtPlugin("io.gatling"     % "gatling-sbt"                % "4.22.0")
addSbtPlugin("org.scalameta"  % "sbt-scalafmt"               % "2.6.2")
addSbtPlugin("org.galaxio"    % "sbt-schema-registry-plugin" % "1.13.0")
addSbtPlugin("org.scoverage"  % "sbt-scoverage"              % "2.4.4")
addSbtPlugin("com.typesafe"   % "sbt-mima-plugin"            % "1.2.1")
addSbtPlugin("ch.epfl.scala"  % "sbt-scalafix"               % "0.14.10")
addSbtPlugin("com.github.sbt" % "sbt-jmh"                    % "0.4.9")
