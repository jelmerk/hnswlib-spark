import com.typesafe.tools.mima.core.{MissingClassProblem, Problem, ProblemFilters}
import scalapb.compiler.Version.grpcJavaVersion
import scalapb.compiler.Version.scalapbVersion
import sys.process.*

val hnswLibVersion = "1.3.0"
val sparkVersion   = settingKey[String]("Spark version")
val venvFolder     = settingKey[String]("Venv folder")
val pythonVersion  = settingKey[String]("Python version")

lazy val createVirtualEnv = taskKey[Unit]("Create venv")
lazy val pyTest           = taskKey[Unit]("Run the python tests")
lazy val black            = taskKey[Unit]("Run the black code formatter")
lazy val blackCheck       = taskKey[Unit]("Run the black code formatter in check mode")
lazy val flake8           = taskKey[Unit]("Run the flake8 style enforcer")
lazy val mypy             = taskKey[Unit]("Run the mypy type checker")
lazy val pyPackage        = taskKey[Unit]("Package python code")
lazy val pyPublish        = taskKey[Unit]("Publish python code")

ThisBuild / organization := "com.github.jelmerk"
ThisBuild / scalaVersion := crossScalaVersions.value.head

ThisBuild / fork := true

ThisBuild / Test / parallelExecution := false

ThisBuild / dynverSonatypeSnapshots := true
ThisBuild / dynverSeparator         := "-"

ThisBuild / javaOptions := Seq(
  "--add-opens=java.base/java.lang=ALL-UNNAMED",
  "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
  "--add-opens=java.base/java.lang.reflect=ALL-UNNAMED",
  "--add-opens=java.base/java.io=ALL-UNNAMED",
  "--add-opens=java.base/java.net=ALL-UNNAMED",
  "--add-opens=java.base/java.nio=ALL-UNNAMED",
  "--add-opens=java.base/java.util=ALL-UNNAMED",
  "--add-opens=java.base/java.util.concurrent=ALL-UNNAMED",
  "--add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED",
  "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
  "--add-opens=java.base/sun.nio.cs=ALL-UNNAMED",
  "--add-opens=java.base/sun.security.action=ALL-UNNAMED",
  "--add-opens=java.base/sun.util.calendar=ALL-UNNAMED",
  "--add-opens=java.security.jgss/sun.security.krb5=ALL-UNNAMED",
  "--add-modules=jdk.incubator.vector"
)

ThisBuild / scalacOptions ++= Seq(
  "-deprecation",
  "-feature",
//  "-Xfatal-warnings",
  "-Wconf:msg=higherKinds.*:silent",
  "-Ywarn-dead-code",
  "-Ywarn-numeric-widen",
  "-Ywarn-unused",
  "-target:jvm-1.8",
  "-encoding",
  "UTF-8"
)

ThisBuild / versionScheme := Some("early-semver")

val grpcVersion = settingKey[String]("gRPC version")

ThisBuild / grpcVersion := (if (sparkVersion.value >= "4.0.0") "1.80.0" else grpcJavaVersion)

ThisBuild / sparkVersion := sys.props.get("sparkVersion").orElse(sys.env.get("SPARK_VERSION")).getOrElse("3.5.10")

ThisBuild / pythonVersion := {
  if (sparkVersion.value >= "4.3.0") "python3.11"
  else if (sparkVersion.value >= "4.1.0") "python3.10"
  else "python3.9"
}

ThisBuild / crossScalaVersions := {
  if (sparkVersion.value >= "4.2.0") {
    Seq("2.13.18")
  } else if (sparkVersion.value >= "4.1.0") {
    Seq("2.13.17")
  } else if (sparkVersion.value >= "4.0.0") {
    Seq("2.13.16")
  } else {
    Seq("2.12.21", "2.13.16")
  }
}

ThisBuild / resolvers += "Local Maven Repository" at "file://" + Path.userHome.absolutePath + "/.m2/repository"

ThisBuild / scapegoatIgnoredFiles := Seq(".*/src_managed/.*")

ThisBuild / scapegoatVersion := (if (scalaVersion.value == "2.13.16") "3.2.2" else "3.4.1")

lazy val publishSettings = Seq(
  pomIncludeRepository := { _ => false },
  licenses             := Seq("Apache License 2.0" -> url("https://www.apache.org/licenses/LICENSE-2.0.html")),
  homepage             := Some(url("https://github.com/jelmerk/hnswlib-spark")),
  scmInfo              := Some(
    ScmInfo(
      url("https://github.com/jelmerk/hnswlib-spark.git"),
      "scm:git@github.com:jelmerk/hnswlib-spark.git"
    )
  ),
  developers := List(
    Developer("jelmerk", "Jelmer Kuperus", "jkuperus@gmail.com", url("https://github.com/jelmerk"))
  ),
  ThisBuild / sonatypeCredentialHost := xerial.sbt.Sonatype.sonatypeCentralHost,
  ThisBuild / credentials += Credentials(
    "Sonatype Nexus Repository Manager",
    xerial.sbt.Sonatype.sonatypeCentralHost,
    sys.env.getOrElse("NEXUS_USER", ""),
    sys.env.getOrElse("NEXUS_PASSWORD", "")
  ),
  publishTo := {
    if (isSnapshot.value) Some("central-snapshots" at "https://central.sonatype.com/repository/maven-snapshots/")
    else sonatypePublishToBundle.value
  },
  sonatypeSessionName := s"[sbt-sonatype] ${name.value} ${version.value}"
)

lazy val noPublishSettings =
  publish / skip := true

lazy val root = (project in file("."))
  .aggregate(uberJar, cosmetic)
  .settings(noPublishSettings, mimaFailOnNoPrevious := false)

lazy val uberJar = (project in file("hnswlib-spark"))
  .settings(
    name := s"hnswlib-spark-uberjar_${sparkVersion.value.split('.').take(2).mkString("_")}",
    noPublishSettings,
    autoScalaLibrary := false,
    Compile / unmanagedResourceDirectories += baseDirectory.value / "src" / "main" / "python",
    Compile / unmanagedResources / includeFilter := {
      val pythonSrcDir = baseDirectory.value / "src" / "main" / "python"
      (file: File) => {
        if (file.getAbsolutePath.startsWith(pythonSrcDir.getAbsolutePath)) file.getName.endsWith(".py")
        else true
      }
    },
    Compile / unmanagedSourceDirectories += baseDirectory.value / "src" / "main" / "python",
    Test / unmanagedSourceDirectories += baseDirectory.value / "src" / "test" / "python",
    Test / envVars += "SPARK_TESTING" -> "1",
    Compile / doc / scalacOptions ++= Seq(
      // generated proto code, and spark package objects that scaladoc picks up from the classpath
      "-skip-packages",
      "com.github.jelmerk.index:com.github.jelmerk.registration:org",
      "-doc-footer",
      s"Hnswlib spark v.${version.value}",
      "-groups",
      "-sourcepath",
      (ThisBuild / baseDirectory).value.getAbsolutePath,
      "-doc-source-url",
      s"https://github.com/jelmerk/hnswlib-spark/tree/v${version.value}€{FILE_PATH}.scala"
    ),
    // Scaladoc reads comments and @group tags only from source, so params inherited from Spark's shared param
    // traits (inputCol, featuresCol, ...) would be listed undocumented. Adding Spark's sharedParams.scala to the
    // doc sources documents them, while -skip-packages org keeps pages for Spark's own classes out.
    Compile / doc / sources ++= {
      val sharedParams = "org/apache/spark/ml/param/shared/sharedParams.scala"
      val mllibSources = ("org.apache.spark" %% "spark-mllib" % sparkVersion.value).sources().intransitive()
      val outDir       = target.value / "spark-sources"
      val jars = dependencyResolution.value
        .retrieve(mllibSources, scalaModuleInfo.value, outDir / "jars", streams.value.log)
        .fold(w => throw w.resolveException, identity)
        .filter(_.getName.endsWith("-sources.jar"))
      jars.distinct.flatMap(jar => IO.unzip(jar, outDir / "src", sharedParams)).distinct
    },
    mimaPreviousArtifacts := previousStableVersion.value
      .map(v => organization.value %% s"hnswlib-spark_${sparkVersion.value.split('.').take(2).mkString("_")}" % v)
      .toSet,
    mimaBinaryIssueFilters += { (problem: Problem) =>
      problem.matchName.exists(_.startsWith("com.github.jelmerk.spark."))
    },
    mimaBinaryIssueFilters ++= Seq(
      ProblemFilters.exclude[MissingClassProblem]("com.github.jelmerk.spark.knn.GrpcTls"),
      ProblemFilters.exclude[MissingClassProblem]("com.github.jelmerk.spark.knn.GrpcTls$")
    ),
    assembly / mainClass := None,
    assembly / assemblyOption ~= {
      _.withIncludeScala(false)
    },
    cleanFiles += baseDirectory.value / "dist",
    assembly / assemblyMergeStrategy := {
      case PathList("META-INF", "io.netty.versions.properties")             => MergeStrategy.first
      case PathList("META-INF", "versions", "9", "module-info.class")       => MergeStrategy.discard
      case PathList("META-INF", "versions", "9", "OSGI-INF", "MANIFEST.MF") => MergeStrategy.discard
      case x                                                                =>
        val oldStrategy = (ThisBuild / assemblyMergeStrategy).value
        oldStrategy(x)
    },
    assembly / assemblyShadeRules := Seq(
      ShadeRule.rename("google.**" -> "com.github.jelmerk.shaded.google.@1").inAll,
      ShadeRule.rename("com.google.**" -> "com.github.jelmerk.shaded.com.google.@1").inAll,
      ShadeRule.rename("io.grpc.**" -> "com.github.jelmerk.shaded.io.grpc.@1").inAll,
      ShadeRule.rename("io.netty.**" -> "com.github.jelmerk.shaded.io.netty.@1").inAll,
      ShadeRule.rename("scalapb.**" -> "com.github.jelmerk.shaded.scalapb.@1").inAll,
      ShadeRule.rename("org.bouncycastle.**" -> "com.github.jelmerk.shaded.org.bouncycastle.@1").inAll
    ),
    Compile / PB.targets := Seq(
      scalapb.gen() -> (Compile / sourceManaged).value / "scalapb"
    ),
    venvFolder       := s"${baseDirectory.value}/.venv",
    createVirtualEnv := {
      val ret = (
        s"${pythonVersion.value} -m venv ${venvFolder.value}" #&&
          s"${venvFolder.value}/bin/pip install wheel==0.42.0 pytest==7.4.3 pyspark[ml]==${sparkVersion.value} black==23.3.0 flake8==5.0.4 mypy==1.13.0 build==1.2.2.post1 twine==6.0.1"
      ).!
      require(ret == 0, "Creating venv failed")
    },
    pyTest := {
      val log = streams.value.log

      val artifactPath = (Compile / assembly).value.getAbsolutePath
      val venv         = venvFolder.value

      if (scalaBinaryVersion.value == "2.12" && sparkVersion.value < "4.0.0" || sparkVersion.value >= "4.0.0") {
        val ret = Process(
          Seq(s"$venv/bin/pytest", "--junitxml=target/test-reports/TEST-python.xml", "src/test/python"),
          cwd = baseDirectory.value,
          extraEnv = "ARTIFACT_PATH" -> artifactPath,
          "PYTHONPATH"     -> s"${baseDirectory.value}/src/main/python",
          "PYSPARK_PYTHON" -> s"$venv/bin/python",
          "SPARK_TESTING"  -> "1"
        ).!
        require(ret == 0, "Python tests failed")
      } else {
        // pyspark packages support just one version of scala. You cannot use 2.13.x because it ships with 2.12.x jars
        log.info(s"Running pyTests for Scala ${scalaVersion.value} and Spark ${sparkVersion.value} is not supported.")
      }
    },
    pyTest     := pyTest.dependsOn(assembly, createVirtualEnv).value,
    blackCheck := {
      val ret = s"${venvFolder.value}/bin/black --check ${baseDirectory.value}/src/main/python".!
      require(ret == 0, "Black failed")
    },
    blackCheck := blackCheck.dependsOn(createVirtualEnv).value,
    black      := {
      val ret = s"${venvFolder.value}/bin/black ${baseDirectory.value}/src/main/python".!
      require(ret == 0, "Black failed")
    },
    black  := black.dependsOn(createVirtualEnv).value,
    flake8 := {
      val ret = s"${venvFolder.value}/bin/flake8 ${baseDirectory.value}/src/main/python".!
      require(ret == 0, "Flake8 failed")
    },
    flake8    := flake8.dependsOn(createVirtualEnv).value,
    mypy      := {
      val ret = Process(
        Seq(s"${venvFolder.value}/bin/mypy", "--config-file", "mypy.ini", "-p", "pyspark_hnsw"),
        cwd = baseDirectory.value
      ).!
      require(ret == 0, "Mypy failed")
    },
    mypy      := mypy.dependsOn(createVirtualEnv).value,
    pyPackage := {
      val venv = venvFolder.value
      val ret  = Process(
        Seq(s"$venv/bin/python", "-m", "build"),
        cwd = baseDirectory.value,
        extraEnv = "VERSION" -> version.value
      ).!
      require(ret == 0, "Build failed")
    },
    pyPackage := pyPackage.dependsOn(createVirtualEnv).value,
    pyPublish := {
      val venv = venvFolder.value
      val ret  = Process(
        Seq(s"$venv/bin/python", "-m", "twine", "upload", "dist/*"),
        cwd = baseDirectory.value
      ).!
      require(ret == 0, "PyPublish failed")
    },
    pyPublish := pyPublish.dependsOn(pyPackage).value,
    dependencyOverrides ++= Seq("grpc-api", "grpc-core", "grpc-netty", "grpc-protobuf", "grpc-protobuf-lite", "grpc-stub", "grpc-util")
      .map(module => "io.grpc" % module % grpcVersion.value),
    libraryDependencies ++= Seq(
      "com.github.jelmerk"    % "hnswlib-utils"        % hnswLibVersion,
      "com.github.jelmerk"    % "hnswlib-core-jdk17"   % hnswLibVersion,
      "com.github.jelmerk"   %% "hnswlib-scala"        % hnswLibVersion,
      "com.thesamet.scalapb" %% "scalapb-runtime-grpc" % scalapbVersion,
      "com.thesamet.scalapb" %% "scalapb-runtime"      % scalapbVersion     % "protobuf",
      "io.grpc"               % "grpc-netty"           % grpcVersion.value,
      "org.bouncycastle"      % "bcpkix-jdk18on"       % "1.87",
      "org.apache.spark"     %% "spark-hive"           % sparkVersion.value % Provided,
      "org.apache.spark"     %% "spark-mllib"          % sparkVersion.value % Provided,
      "org.scalatest"        %% "scalatest"            % "3.2.20"           % Test,
      "com.github.jbellis"    % "jamm"                 % "0.4.0"            % Test
    )
  )

// spark cannot resolve artifacts with classifiers so we replace the main artifact
//
// See: https://issues.apache.org/jira/browse/SPARK-20075
// See: https://github.com/sbt/sbt-assembly/blob/develop/README.md#q-despite-the-concerned-friends-i-still-want-publish-%C3%BCber-jars-what-advice-do-you-have
lazy val cosmetic = project
  .settings(
    name                 := s"hnswlib-spark_${sparkVersion.value.split('.').take(2).mkString("_")}",
    Compile / packageBin := (uberJar / assembly).value,
    Compile / packageDoc := (uberJar / Compile / packageDoc).value,
    Compile / packageSrc := (uberJar / Compile / packageSrc).value,
    autoScalaLibrary     := false,
    mimaFailOnNoPrevious := false,
    publishSettings
  )
