package com.github.jelmerk.examples.jaccard

import org.apache.spark.ml.linalg.{SparseVector, Vector}

/** Weighted Jaccard distance between two vectors of non-negative values: one minus the sum of the element-wise minimums
  * divided by the sum of the element-wise maximums. For vectors of zeros and ones this is one minus the number of
  * non-zero indices they share divided by the number of non-zero indices of either.
  */
class JaccardDistance extends ((Vector, Vector) => Double) with Serializable {

  override def apply(u: Vector, v: Vector): Double = (u, v) match {
    case (us: SparseVector, vs: SparseVector) => sparseDistance(us, vs)
    case _                                    => denseDistance(u.toArray, v.toArray)
  }

  private def sparseDistance(u: SparseVector, v: SparseVector): Double = {
    val ui = u.indices
    val uv = u.values
    val vi = v.indices
    val vv = v.values

    var min = 0.0
    var max = 0.0
    var i   = 0
    var j   = 0

    while (i < ui.length && j < vi.length) {
      if (ui(i) == vi(j)) {
        min += math.min(uv(i), vv(j))
        max += math.max(uv(i), vv(j))
        i += 1
        j += 1
      } else if (ui(i) < vi(j)) {
        max += uv(i)
        i += 1
      } else {
        max += vv(j)
        j += 1
      }
    }
    while (i < ui.length) {
      max += uv(i)
      i += 1
    }
    while (j < vi.length) {
      max += vv(j)
      j += 1
    }

    distance(min, max)
  }

  private def denseDistance(u: Array[Double], v: Array[Double]): Double = {
    var min = 0.0
    var max = 0.0
    var i   = 0
    while (i < u.length) {
      min += math.min(u(i), v(i))
      max += math.max(u(i), v(i))
      i += 1
    }
    distance(min, max)
  }

  private def distance(min: Double, max: Double): Double = if (max == 0.0) 0.0 else 1.0 - min / max
}
