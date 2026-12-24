package com.github.jelmerk.spark.linalg.functions

import com.github.jelmerk.spark.quantization.Sq8Vector

/** Distance functions for [[Sq8Vector]] codes. Both codes must come from the same quantizer model. */
object Sq8VectorDistanceFunctions {

  /** Approximates the euclidean distance between the vectors the codes were made from. */
  def euclideanDistance(u: Sq8Vector, v: Sq8Vector): Float = euclidean(u, squaredDifference(u.code, v.code))

  /** Approximates the euclidean distance between the vectors the codes were made from using the JDK 17 vector API. */
  def vectorApiEuclideanDistance(u: Sq8Vector, v: Sq8Vector): Float =
    euclidean(u, VectorApiSq8Kernels.squaredDifference(u.code, v.code))

  /** Approximates one minus the inner product of the vectors the codes were made from. */
  def innerProduct(u: Sq8Vector, v: Sq8Vector): Float = oneMinusInnerProduct(u, v, dotProduct(u.code, v.code))

  /** Approximates one minus the inner product of the vectors the codes were made from using the JDK 17 vector API. */
  def vectorApiInnerProduct(u: Sq8Vector, v: Sq8Vector): Float =
    oneMinusInnerProduct(u, v, VectorApiSq8Kernels.dotProduct(u.code, v.code))

  private def euclidean(u: Sq8Vector, squaredDifference: Int): Float =
    u.scale * math.sqrt(squaredDifference.toDouble).toFloat

  private def oneMinusInnerProduct(u: Sq8Vector, v: Sq8Vector, dotProduct: Int): Float =
    1 - (u.scale * u.scale * dotProduct + u.correction + v.correction)

  private def squaredDifference(a: Array[Byte], b: Array[Byte]): Int = {
    var sum = 0
    var i   = 0
    while (i < a.length) {
      val diff = (a(i) & 0xff) - (b(i) & 0xff)
      sum += diff * diff
      i += 1
    }
    sum
  }

  private def dotProduct(a: Array[Byte], b: Array[Byte]): Int = {
    var dot = 0
    var i   = 0
    while (i < a.length) {
      dot += (a(i) & 0xff) * (b(i) & 0xff)
      i += 1
    }
    dot
  }
}
