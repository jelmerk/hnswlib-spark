addSbtPlugin("com.eed3si9n"            % "sbt-assembly"    % "2.5.0")
addSbtPlugin("com.github.sbt"          % "sbt-dynver"      % "5.2.0")
addSbtPlugin("com.github.sbt"          % "sbt-pgp"         % "2.4.0")
addSbtPlugin("org.xerial.sbt"          % "sbt-sonatype"    % "3.12.2")
addSbtPlugin("org.scalameta"           % "sbt-scalafmt"    % "2.6.2")
addSbtPlugin("com.thesamet"            % "sbt-protoc"      % "1.0.8")
addSbtPlugin("com.sksamuel.scapegoat" %% "sbt-scapegoat"   % "1.2.13")
addSbtPlugin("com.typesafe"            % "sbt-mima-plugin" % "1.1.6")

val sparkVersion = sys.props.get("sparkVersion").orElse(sys.env.get("SPARK_VERSION")).getOrElse("3.5.10")

if (sparkVersion.startsWith("4.")) {
  libraryDependencies += "com.thesamet.scalapb" %% "compilerplugin" % "0.11.17"
} else {
  libraryDependencies += "com.thesamet.scalapb" %% "compilerplugin" % "0.11.11"
}
