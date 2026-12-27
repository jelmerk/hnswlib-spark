package com.github.jelmerk.spark.partitioning

import scala.util.Random

import com.github.jelmerk.hnswlib.scala.doubleEuclideanDistance

/** k-means on points held in memory, with k-means++ initialisation and Lloyd iterations. */
private[partitioning] object LocalKMeans {

  /** @param points
    *   the points to cluster
    * @param k
    *   the number of clusters
    * @param maxIter
    *   the maximum number of Lloyd iterations
    * @param tol
    *   iterations stop when no centroid moves more than this distance
    * @param spherical
    *   whether centroids are normalized to unit length
    * @return
    *   at most k centroids, fewer when there are fewer points
    */
  def fit(
      points: IndexedSeq[Array[Double]],
      k: Int,
      maxIter: Int,
      tol: Double,
      spherical: Boolean,
      random: Random
  ): Seq[Array[Double]] =
    if (points.length <= k) {
      points.map(_.clone())
    } else {
      var centroids = initialize(points, k, random)
      var iteration = 0
      var converged = false
      while (iteration < maxIter && !converged) {
        val current = Centroids(centroids)
        val sums    = Array.fill(k)(Array.emptyDoubleArray)
        val counts  = new Array[Long](k)
        points.foreach { p =>
          val c = current.nearest(p)
          sums(c) = Centroids.addInPlace(sums(c), p)
          counts(c) += 1
        }

        val updated = centroids.indices.map { c =>
          if (counts(c) == 0) centroids(c)
          else {
            val mean = sums(c).map(_ / counts(c))
            if (spherical) Centroids.normalize(mean) else mean
          }
        }

        converged = centroids.indices.forall(c => doubleEuclideanDistance(centroids(c), updated(c)) <= tol)
        centroids = updated
        iteration += 1
      }
      centroids
    }

  private def initialize(points: IndexedSeq[Array[Double]], k: Int, random: Random): IndexedSeq[Array[Double]] = {
    val chosen = new Array[Array[Double]](k)
    chosen(0) = points(random.nextInt(points.length))
    val minDistances = points.map(p => math.pow(doubleEuclideanDistance(p, chosen(0)), 2)).toArray
    var numChosen    = 1
    while (numChosen < k) {
      val total = minDistances.sum
      val next  =
        if (total <= 0.0) random.nextInt(points.length)
        else {
          val target     = random.nextDouble() * total
          var cumulative = 0.0
          var i          = 0
          while (i < points.length - 1 && cumulative + minDistances(i) < target) {
            cumulative += minDistances(i)
            i += 1
          }
          i
        }
      chosen(numChosen) = points(next)
      var i = 0
      while (i < points.length) {
        minDistances(i) = math.min(minDistances(i), math.pow(doubleEuclideanDistance(points(i), chosen(numChosen)), 2))
        i += 1
      }
      numChosen += 1
    }
    chosen.map(_.clone()).toIndexedSeq
  }
}
