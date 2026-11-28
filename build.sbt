ThisBuild / scalaVersion := "2.12.18"
ThisBuild / version := "1.0.0"
ThisBuild / organization := "assignment.sales"

lazy val root = (project in file("."))
  .settings(
    name := "SalesDataFrameSparkAssignment",
    libraryDependencies += "org.apache.spark" %% "spark-sql" % "3.5.5"
  )
