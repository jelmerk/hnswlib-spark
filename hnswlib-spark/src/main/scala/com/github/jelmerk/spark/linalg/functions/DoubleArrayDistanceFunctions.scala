package com.github.jelmerk.spark.linalg.functions

import com.github.jelmerk.hnswlib.scala._
import com.github.jelmerk.spark.annotation.Since

/** Distance functions for double arrays that return a finite distance for zero and constant vectors. */
@Since("2.0.0")
object DoubleArrayDistanceFunctions {

  /** Calculates the cosine distance. A zero vector has distance 1 to every vector. */
  @Since("2.0.0")
  def cosineDistance(u: Array[Double], v: Array[Double]): Double = replaceNaN(doubleCosineDistance(u, v), 1d)

  /** Calculates the Bray Curtis distance. Two zero vectors have distance 0. */
  @Since("2.0.0")
  def brayCurtisDistance(u: Array[Double], v: Array[Double]): Double =
    replaceNaN(doubleBrayCurtisDistance(u, v), 0d)

  /** Calculates the correlation distance. A constant vector has distance 1 to every vector. */
  @Since("2.0.0")
  def correlationDistance(u: Array[Double], v: Array[Double]): Double =
    replaceNaN(doubleCorrelationDistance(u, v), 1d)

  private def replaceNaN(distance: Double, replacement: Double): Double =
    if (distance.isNaN) replacement else distance
}
