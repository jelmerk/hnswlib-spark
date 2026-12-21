package com.github.jelmerk.spark.partitioning

import scala.util.Random

/** Splits oversized clusters with recursive 2-means on a sample of their members. */
private[partitioning] object Splitting {

  private val MaxDepth   = 10
  private val Iterations = 10

  /** @param centroid
    *   the centroid of the cluster
    * @param members
    *   a sample of the members of the cluster
    * @param size
    *   the estimated size of the cluster
    * @param maxSize
    *   the size above which a cluster is split
    * @return
    *   the centroids that replace the cluster
    */
  def split(
      centroid: Array[Double],
      members: IndexedSeq[Array[Double]],
      size: Double,
      maxSize: Double,
      spherical: Boolean,
      random: Random
  ): Seq[Array[Double]] = {

    def recurse(
        current: Array[Double],
        currentMembers: IndexedSeq[Array[Double]],
        currentSize: Double,
        depth: Int
    ): Seq[Array[Double]] =
      if (currentSize <= maxSize || currentMembers.length < 2 || depth >= MaxDepth) {
        Seq(current)
      } else {
        val (left, right)               = twoMeans(currentMembers, spherical, random)
        val children                    = Centroids(Seq(left, right))
        val (leftMembers, rightMembers) = currentMembers.partition(m => children.nearest(m) == 0)
        if (leftMembers.isEmpty || rightMembers.isEmpty) {
          Seq(current)
        } else {
          val leftSize = currentSize * leftMembers.length / currentMembers.length
          recurse(left, leftMembers, leftSize, depth + 1) ++ recurse(
            right,
            rightMembers,
            currentSize - leftSize,
            depth + 1
          )
        }
      }

    recurse(centroid, members, size, 0)
  }

  private def twoMeans(
      members: IndexedSeq[Array[Double]],
      spherical: Boolean,
      random: Random
  ): (Array[Double], Array[Double]) = {
    val first  = members(random.nextInt(members.length))
    val second = members.foldLeft(first)((farthest, m) =>
      if (squaredDistance(m, first) > squaredDistance(farthest, first)) m else farthest
    )

    var centroids = (first.clone(), second.clone())
    var iteration = 0
    while (iteration < Iterations) {
      val current       = Centroids(Seq(centroids._1, centroids._2))
      val (left, right) = members.partition(m => current.nearest(m) == 0)
      if (left.nonEmpty && right.nonEmpty) {
        centroids = (mean(left, spherical), mean(right, spherical))
      }
      iteration += 1
    }
    centroids
  }

  private def mean(vectors: IndexedSeq[Array[Double]], spherical: Boolean): Array[Double] = {
    val sum    = vectors.foldLeft(Array.emptyDoubleArray)(Centroids.addInPlace)
    val result = sum.map(_ / vectors.length)
    if (spherical) Centroids.normalize(result) else result
  }

  private def squaredDistance(a: Array[Double], b: Array[Double]): Double = {
    var sum = 0.0
    var i   = 0
    while (i < a.length) {
      val d = a(i) - b(i)
      sum += d * d
      i += 1
    }
    sum
  }
}
