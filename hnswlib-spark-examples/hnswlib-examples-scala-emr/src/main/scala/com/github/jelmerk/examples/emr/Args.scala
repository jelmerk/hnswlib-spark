package com.github.jelmerk.examples.emr

private[emr] final class Args(values: Map[String, String]) {

  def apply(name: String): String =
    values.getOrElse(name, throw new IllegalArgumentException(s"Missing required argument --$name"))

  def int(name: String): Int = apply(name).toInt

  def double(name: String): Double = apply(name).toDouble
}

private[emr] object Args {

  def apply(args: Array[String]): Args =
    new Args(
      args
        .grouped(2)
        .map {
          case Array(name, value) if name.startsWith("--") => name.drop(2) -> value
          case other => throw new IllegalArgumentException(s"Expected --name value but got ${other.mkString(" ")}")
        }
        .toMap
    )
}
