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
        LocalKMeans.fit(currentMembers, 2, Iterations, 0.0, spherical, random) match {
          case Seq(left, right) =>
            val children                    = Centroids(Seq(left, right))
            val (leftMembers, rightMembers) = currentMembers.partition(m => children.nearest(m) == 0)
            if (leftMembers.isEmpty || rightMembers.isEmpty) {
              Seq(current)
            } else {
              val leftSize = currentSize * leftMembers.length / currentMembers.length
              recurse(left, leftMembers, leftSize, depth + 1) ++
              recurse(right, rightMembers, currentSize - leftSize, depth + 1)
            }
          case _ => Seq(current)
        }
      }

    recurse(centroid, members, size, 0)
  }
}
