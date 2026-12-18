name         := "hnswlib-examples-scala-emr"
version      := "0.1.0"
scalaVersion := "2.13.17"

javacOptions ++= Seq("--release", "17")
scalacOptions ++= Seq("-release", "17", "-deprecation", "-feature")

libraryDependencies ++= Seq(
  "org.apache.spark"   %% "spark-mllib"       % "4.1.3"        % Provided,
  "com.github.jelmerk" %% "hnswlib-spark_4_1" % "2.0.0-beta.9" % Provided
)

Compile / packageBin / artifactPath := target.value / "hnswlib-examples-scala-emr.jar"
