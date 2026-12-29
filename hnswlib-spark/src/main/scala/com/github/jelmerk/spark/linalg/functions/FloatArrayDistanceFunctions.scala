package com.github.jelmerk.spark.linalg.functions

import com.github.jelmerk.hnswlib.scala._
import com.github.jelmerk.hnswlib.scala.jdk17DistanceFunctions.{
  vectorFloatBrayCurtisDistance,
  vectorFloatCosineDistance
}
import com.github.jelmerk.spark.annotation.Since

/** Distance functions for float arrays that return a finite distance for zero and constant vectors. */
@Since("2.0.0")
object FloatArrayDistanceFunctions {

  /** Calculates the cosine distance. A zero vector has distance 1 to every vector. */
  @Since("2.0.0")
  def cosineDistance(u: Array[Float], v: Array[Float]): Float = replaceNaN(floatCosineDistance(u, v), 1f)

  /** Calculates the cosine distance using the JDK 17 vector API. A zero vector has distance 1 to every vector. */
  @Since("2.0.0")
  def vectorApiCosineDistance(u: Array[Float], v: Array[Float]): Float =
    replaceNaN(vectorFloatCosineDistance(u, v), 1f)

  /** Calculates the Bray Curtis distance. Two zero vectors have distance 0. */
  @Since("2.0.0")
  def brayCurtisDistance(u: Array[Float], v: Array[Float]): Float = replaceNaN(floatBrayCurtisDistance(u, v), 0f)

  /** Calculates the Bray Curtis distance using the JDK 17 vector API. Two zero vectors have distance 0. */
  @Since("2.0.0")
  def vectorApiBrayCurtisDistance(u: Array[Float], v: Array[Float]): Float =
    replaceNaN(vectorFloatBrayCurtisDistance(u, v), 0f)

  /** Calculates the correlation distance. A constant vector has distance 1 to every vector. */
  @Since("2.0.0")
  def correlationDistance(u: Array[Float], v: Array[Float]): Float = replaceNaN(floatCorrelationDistance(u, v), 1f)

  private def replaceNaN(distance: Float, replacement: Float): Float =
    if (distance.isNaN) replacement else distance
}
