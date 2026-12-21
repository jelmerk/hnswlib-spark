package com.github.jelmerk.spark.partitioning

/** Dense centroids stored row by row in a single array.
  *
  * @param numClusters
  *   number of centroids
  * @param dimensions
  *   dimensionality of each centroid
  * @param values
  *   the centroid values, centroid c occupies indices `c * dimensions until (c + 1) * dimensions`
  * @param indexBytes
  *   a serialized [[CentroidIndex]] over the centroids. Without it nearest centroids are found by comparing with every
  *   centroid
  */
private[partitioning] final class Centroids(
    val numClusters: Int,
    val dimensions: Int,
    val values: Array[Double],
    val indexBytes: Option[Array[Byte]] = None
) extends Serializable {

  if (values.length != numClusters * dimensions) {
    throw new IllegalArgumentException("Centroid values do not match the number of clusters.")
  }

  private val squaredNorms: Array[Double] = Array.tabulate(numClusters) { c =>
    val offset = c * dimensions
    var sum    = 0.0
    var i      = 0
    while (i < dimensions) {
      val v = values(offset + i)
      sum += v * v
      i += 1
    }
    sum
  }

  @transient private lazy val index: Option[CentroidIndex.Index] = indexBytes.map(CentroidIndex.load)

  def hasIndex: Boolean = indexBytes.isDefined

  def withIndex(): Centroids = new Centroids(numClusters, dimensions, values, Some(CentroidIndex.build(this)))

  def centroid(cluster: Int): Array[Double] =
    java.util.Arrays.copyOfRange(values, cluster * dimensions, (cluster + 1) * dimensions)

  /** Squared euclidean distance from the vector to every centroid. */
  def squaredDistances(vector: Array[Double]): Array[Double] = {
    checkDimensions(vector)
    val vectorNorm = Centroids.dot(vector, vector)
    val distances  = new Array[Double](numClusters)
    var c          = 0
    while (c < numClusters) {
      val offset = c * dimensions
      var dot    = 0.0
      var i      = 0
      while (i < dimensions) {
        dot += vector(i) * values(offset + i)
        i += 1
      }
      distances(c) = math.max(0.0, vectorNorm + squaredNorms(c) - 2.0 * dot)
      c += 1
    }
    distances
  }

  /** The nearest and second nearest centroid. The second nearest is -1 when there is only one centroid. */
  def nearestTwo(vector: Array[Double]): (Int, Int) = index match {
    case Some(centroidIndex) =>
      checkDimensions(vector)
      val (clusters, _) = CentroidIndex.nearest(centroidIndex, vector, 2)
      (clusters(0), if (clusters.length > 1) clusters(1) else -1)
    case None => exactNearestTwo(vector)
  }

  def nearest(vector: Array[Double]): Int = nearestTwo(vector)._1

  /** The k nearest clusters to the vector and their squared distances, nearest first. */
  def nearestClusters(vector: Array[Double], k: Int): (Array[Int], Array[Double]) = index match {
    case Some(centroidIndex) =>
      checkDimensions(vector)
      CentroidIndex.nearest(centroidIndex, vector, k)
    case None =>
      val distances = squaredDistances(vector)
      val clusters  = Routing.sortedClusters(distances).take(k)
      (clusters, clusters.map(distances(_)))
  }

  private def exactNearestTwo(vector: Array[Double]): (Int, Int) = {
    val distances = squaredDistances(vector)
    var first     = -1
    var second    = -1
    var c         = 0
    while (c < numClusters) {
      if (first < 0 || distances(c) < distances(first)) {
        second = first
        first = c
      } else if (second < 0 || distances(c) < distances(second)) {
        second = c
      }
      c += 1
    }
    (first, second)
  }

  private def checkDimensions(vector: Array[Double]): Unit =
    if (vector.length != dimensions) {
      throw new IllegalArgumentException(
        s"Vector has ${vector.length} dimensions but the partitioner was fitted on $dimensions dimensions."
      )
    }
}

private[partitioning] object Centroids {

  def apply(centroids: Seq[Array[Double]], indexBytes: Option[Array[Byte]] = None): Centroids = {
    val dimensions = centroids.headOption
      .map(_.length)
      .getOrElse(throw new IllegalArgumentException("At least one centroid is required."))
    val values = new Array[Double](centroids.size * dimensions)
    centroids.zipWithIndex.foreach { case (centroid, c) =>
      if (centroid.length != dimensions) {
        throw new IllegalArgumentException("All centroids must have the same dimensions.")
      }
      System.arraycopy(centroid, 0, values, c * dimensions, dimensions)
    }
    new Centroids(centroids.size, dimensions, values, indexBytes)
  }

  def dot(a: Array[Double], b: Array[Double]): Double = {
    var sum = 0.0
    var i   = 0
    while (i < a.length) {
      sum += a(i) * b(i)
      i += 1
    }
    sum
  }

  /** Adds `b` to `a`, reusing `a` when it is not empty. */
  def addInPlace(a: Array[Double], b: Array[Double]): Array[Double] =
    if (a.isEmpty) b.clone()
    else if (b.isEmpty) a
    else {
      var i = 0
      while (i < a.length) {
        a(i) += b(i)
        i += 1
      }
      a
    }

  def normalize(vector: Array[Double]): Array[Double] = {
    val norm = math.sqrt(dot(vector, vector))
    if (norm > 0.0) vector.map(_ / norm) else vector
  }
}
