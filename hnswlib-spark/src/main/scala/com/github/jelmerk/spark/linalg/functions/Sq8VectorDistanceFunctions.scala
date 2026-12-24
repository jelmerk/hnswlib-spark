package com.github.jelmerk.spark.linalg.functions

import com.github.jelmerk.spark.quantization.Sq8Vector

/** Distance functions for [[Sq8Vector]] codes. Both codes must come from the same quantizer model. */
object Sq8VectorDistanceFunctions {

  /** Approximates the euclidean distance between the vectors the codes were made from. */
  def euclideanDistance(u: Sq8Vector, v: Sq8Vector): Float = {
    val a   = u.code
    val b   = v.code
    var sum = 0
    var i   = 0
    while (i < a.length) {
      val diff = (a(i) & 0xff) - (b(i) & 0xff)
      sum += diff * diff
      i += 1
    }
    u.scale * math.sqrt(sum.toDouble).toFloat
  }

  /** Approximates one minus the inner product of the vectors the codes were made from. */
  def innerProduct(u: Sq8Vector, v: Sq8Vector): Float = {
    val a   = u.code
    val b   = v.code
    var dot = 0
    var i   = 0
    while (i < a.length) {
      dot += (a(i) & 0xff) * (b(i) & 0xff)
      i += 1
    }
    1 - (u.scale * u.scale * dot + u.correction + v.correction)
  }
}
