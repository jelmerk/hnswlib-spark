organization       := "com.github.jelmerk"
name               := "hnswlib-examples-jaccard-distance"
version            := "0.1.0"
crossScalaVersions := Seq("2.12.18", "2.13.16")
scalaVersion       := crossScalaVersions.value.head

scalacOptions ++= Seq("-release", "8", "-deprecation", "-feature")

libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-mllib" % "3.5.4"  % Provided,
  "org.scalatest"    %% "scalatest"   % "3.2.20" % Test
)

pomIncludeRepository := { _ => false }
licenses             := Seq("Apache License 2.0" -> url("https://www.apache.org/licenses/LICENSE-2.0.html"))
homepage             := Some(url("https://github.com/jelmerk/hnswlib-spark"))
scmInfo := Some(
  ScmInfo(url("https://github.com/jelmerk/hnswlib-spark.git"), "scm:git@github.com:jelmerk/hnswlib-spark.git")
)
developers := List(
  Developer("jelmerk", "Jelmer Kuperus", "jkuperus@gmail.com", url("https://github.com/jelmerk"))
)

ThisBuild / sonatypeCredentialHost := xerial.sbt.Sonatype.sonatypeCentralHost
publishTo                          := sonatypePublishToBundle.value
