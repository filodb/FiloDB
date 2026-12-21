import Dependencies._
import FiloSettings._
import RustPlugin._
import com.typesafe.sbt.SbtMultiJvm.MultiJvmKeys.MultiJvm
import io.gatling.sbt.GatlingPlugin
import pl.project13.scala.sbt.JmhPlugin
import sbt._
import sbt.Keys.{libraryDependencies, _}
import sbtprotoc.ProtocPlugin.autoImport.PB

// All of the submodules are defined here.
// This works around an issue where things in multiple build.sbt files cannot reference one another.
// This way references can be shared.
object Submodules {

  lazy val memory = (project in file("memory"))
    .settings(
      commonSettings,
      assemblySettings,
      name := "filodb-memory",
      scalacOptions += "-language:postfixOps",
      libraryDependencies ++= memoryDeps
    )

  lazy val grpc = (project in file("grpc"))
    .dependsOn(core % "compile->compile; test->test")
    .settings(
      commonSettings,
      name := "filodb-grpc",
      scalacOptions += "-language:postfixOps",
      libraryDependencies ++= grpcDeps,
      // Java sources here are all protoc/grpc generated; their lint warnings aren't actionable
      javacOptions := javacOptions.value.filterNot(_.startsWith("-Xlint")) :+ "-Xlint:none",
      PB.protocVersion := "3.21.7",
      Compile / PB.targets := Seq(
        PB.gens.java  -> (Compile / sourceManaged).value,
        PB.gens.plugin("grpc-java")      -> (Compile / sourceManaged).value,
      )
  )

  lazy val core = (project in file("core"))
    .enablePlugins(RustPlugin)
    .dependsOn(memory % "compile->compile; test->test")
    .settings(
      commonSettings,
      name := "filodb-core",
      scalacOptions += "-language:postfixOps",
      // Remove -Xfatal-warnings for core module due to unavoidable JDK 21 deprecations in Unsafe API
      scalacOptions := scalacOptions.value.filterNot(_ == "-Xfatal-warnings"),
      assemblySettings,
      libraryDependencies ++= coreDeps
    )

  lazy val coordinator = (project in file("coordinator"))
    .dependsOn(core % "compile->compile; test->test")
    .dependsOn(query % "compile->compile; test->test")
    .dependsOn(prometheus % "compile->compile; test->test")
    .configs(MultiJvm)
    .settings(
      commonSettings,
      multiJvmSettings,
      testMultiJvmToo,
      name := "filodb-coordinator",
      libraryDependencies ++= coordDeps,
      libraryDependencies +=
      "com.typesafe.akka" %% "akka-contrib" % akkaVersion exclude(
        "com.typesafe.akka", s"akka-persistence-experimental_${scalaBinaryVersion.value}")
    )

  lazy val prometheus = (project in file("prometheus"))
    .dependsOn(core % "compile->compile; test->test")
    .dependsOn(query % "compile->compile; test->test")
    .settings(
      commonSettings,
      name := "filodb-prometheus",
      // Java sources here are all generated (ANTLR parser, protobuf RemoteStorage); lint warnings aren't actionable
      javacOptions := javacOptions.value.filterNot(_.startsWith("-Xlint")) :+ "-Xlint:none",
      Compile / packageDoc / publishArtifact := false,
      Compile / doc / sources := Seq.empty,
      assemblySettings,
      libraryDependencies ++= promDeps
    )

  lazy val query = (project in file("query"))
    .dependsOn(core % "compile->compile; test->test")
    .dependsOn(grpc % "compile->compile")
    .settings(
      libraryDependencies ++= queryDeps,
      commonSettings,
      scalacOptions += "-language:postfixOps",
      assemblySettings,
      name := "filodb-query"
    )

  lazy val cassandra = (project in file("cassandra"))
    .dependsOn(core % "compile->compile; test->test", coordinator)
    .settings(
      commonSettings,
      name := "filodb-cassandra",
      Test / baseDirectory := file("."),   // since we have a config using FiloDB project root as relative path
      libraryDependencies ++= cassDeps
    )

  lazy val cli = (project in file("cli"))
    .dependsOn(prometheus % "compile->compile; test->test")
    .dependsOn(core, coordinator % "test->test", cassandra)
    .settings(
      commonSettings,
      name := "filodb-cli",
      libraryDependencies ++= cliDeps,
      assemblySettings,
      cliAssemblySettings
    )

  lazy val kafka = (project in file("kafka"))
    .dependsOn(
      core % "compile->compile",
      coordinator % "compile->compile; test->test"
    )
    .configs(MultiJvm)
    .settings(
      name := "filodb-kafka",
      commonSettings,
      kafkaSettings,
      assemblySettings,
      libraryDependencies ++= kafkaDeps
    )

  lazy val sparkJobs = (project in file("spark-jobs"))
    .dependsOn(cassandra, core % "compile->compile; test->test")
    .settings(
      commonSettings,
      FiloSettings.testSettings,
      name := "spark-jobs",
      Test / fork := true,
      Test / classLoaderLayeringStrategy := ClassLoaderLayeringStrategy.Flat,
      Test / baseDirectory := file("."),   // since we have a config using FiloDB project root as relative path
      assemblySettings,
      scalacOptions += "-language:postfixOps",
      libraryDependencies ++= sparkJobsDeps
    )

  lazy val bootstrapper = (project in file("akka-bootstrapper"))
    .configs(MultiJvm)
    .settings(
      commonSettings,
      multiJvmMaybeSettings,
      name := "akka-bootstrapper",
      libraryDependencies ++= bootstrapperDeps
    )

  lazy val http = (project in file("http"))
    .dependsOn(core, grpc, coordinator % "compile->compile; test->test")
    .settings(
      commonSettings,
      name := "http",
      libraryDependencies ++= httpDeps
    )

  lazy val standalone = (project in file("standalone"))
    .dependsOn(core, prometheus % "test->test", coordinator % "compile->compile; test->test",
      cassandra, kafka, http, bootstrapper, gateway % Test)
    .configs(MultiJvm)
    .settings(
      commonSettings,
      multiJvmMaybeSettings,
      assemblySettings,
      libraryDependencies ++= standaloneDeps
    )

  // standalone does not depend on spark-jobs, but the idea is to simplify packaging and versioning

  //  lazy val spark = (project in file("spark"))
  //    .dependsOn(core % "compile->compile; test->test; it->test",
  //      coordinator % "compile->compile; test->test",
  //      cassandra % "compile->compile; test->test; it->test")
  //    .configs( IntegrationTest )
  //    .settings(
  //      name := "filodb-spark",
  //      commonSettings,
  //      libraryDependencies ++= sparkDeps,
  //      itSettings,
  //      jvmPerTestSettings,
  //      assemblyExcludeScala,
  //    // Disable tests for now since lots of work remaining to enable Spark
  //      test := {}
  //    )

  lazy val jmh = (project in file("jmh"))
    .enablePlugins(JmhPlugin)
    .dependsOn(core % "compile->compile; compile->test", gateway, standalone)
    .settings(
      commonSettings,
      name := "filodb-jmh",
      libraryDependencies ++= jmhDeps,
      publish := {}
    )

  //  lazy val stress = (project in file("stress"))
  //    .dependsOn(spark)
  //    .settings(
  //      commonSettings,
  //      name := "filodb-stress",
  //      libraryDependencies ++= stressDeps,
  //      assemblyExcludeScala
  //    )

  lazy val gateway = (project in file("gateway"))
    .dependsOn(coordinator % "compile->compile; test->test", prometheus, cassandra, kafka)
    .settings(
      commonSettings,
      name := "filodb-gateway",
      libraryDependencies ++= gatewayDeps,
      gatewayAssemblySettings,
      Compile / PB.protoSources += baseDirectory.value / "src" / "main" / "protobuf",
      Compile / PB.targets := Seq(
        scalapb.gen() -> (Compile / sourceManaged).value
      )
    )

  lazy val gatling = (project in file("gatling"))
    .enablePlugins(GatlingPlugin)
    .settings(
      commonSettings,
      name := "filodb-gatling",
      libraryDependencies ++= gatlingDeps,
      publish := {},
      publishM2 := {}
    )
}
