ThisBuild / version      := "0.1.0"
ThisBuild / scalaVersion := "3.3.4"

val sparkVersion  = "4.0.2"
val hadoopVersion = "3.4.1"

lazy val root = (project in file("."))
  .settings(
    name := "generic-silver-etl",
    libraryDependencies ++= Seq(
      ("org.apache.spark" %% "spark-core" % sparkVersion % Provided)
        .cross(CrossVersion.for3Use2_13),
      ("org.apache.spark" %% "spark-sql" % sparkVersion % Provided)
        .cross(CrossVersion.for3Use2_13),
      "org.apache.hadoop" % "hadoop-aws" % hadoopVersion % Provided,
      "org.postgresql" % "postgresql" % "42.7.4",
      "com.lihaoyi" %% "upickle" % "4.0.2",
      ("org.scalatest" %% "scalatest" % "3.2.19" % Test)
        .exclude("org.scala-lang.modules", "scala-xml_3")
    ),
    scalacOptions ++= Seq("-release:17", "-deprecation", "-feature", "-unchecked")
  )