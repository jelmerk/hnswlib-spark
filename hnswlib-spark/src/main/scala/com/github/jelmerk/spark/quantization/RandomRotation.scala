package com.github.jelmerk.spark.quantization

import java.util.Random

/** A random orthogonal matrix, the same for the same number of dimensions and seed.
  *
  * @param dimensions
  *   number of rows and columns
  * @param matrix
  *   the rows of the matrix, one after the other
  */
private[quantization] final class RandomRotation private (val dimensions: Int, matrix: Array[Float])
    extends Serializable {

  /** Multiplies `vector` by the matrix. */
  def rotate(vector: Array[Float]): Array[Float] = {
    val result = new Array[Float](dimensions)
    var row    = 0
    while (row < dimensions) {
      val offset = row * dimensions
      var sum    = 0f
      var column = 0
      while (column < dimensions) {
        sum += matrix(offset + column) * vector(column)
        column += 1
      }
      result(row) = sum
      row += 1
    }
    result
  }
}

private[quantization] object RandomRotation {

  /** Creates the rotation for `dimensions` and `seed` by orthonormalizing a matrix of standard normal values with the
    * modified Gram-Schmidt process.
    */
  def apply(dimensions: Int, seed: Long): RandomRotation = {
    val random = new Random(seed)
    val rows   = Array.fill(dimensions, dimensions)(random.nextGaussian())

    for (i <- 0 until dimensions) {
      val row = rows(i)
      for (j <- 0 until i) {
        val previous = rows(j)
        var dot      = 0d
        for (k <- 0 until dimensions) dot += row(k) * previous(k)
        for (k <- 0 until dimensions) row(k) -= dot * previous(k)
      }
      val norm = math.sqrt(row.map(v => v * v).sum)
      for (k <- 0 until dimensions) row(k) /= norm
    }

    new RandomRotation(dimensions, rows.flatten.map(_.toFloat))
  }
}
