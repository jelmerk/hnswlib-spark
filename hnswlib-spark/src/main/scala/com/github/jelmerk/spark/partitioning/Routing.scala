package com.github.jelmerk.spark.partitioning

import scala.collection.mutable

/** Selects the partitions a query is sent to, by walking the fine clusters from nearest to farthest. */
private[partitioning] object Routing {

  val Strategies: Set[String] = Set("fixed", "adaptive")

  private val InitialCandidates = 64
  private val CandidateGrowth   = 4

  /** Selects partitions using the clusters nearest to the query, asking for more clusters when the nearest ones do not
    * decide the selection.
    *
    * @param nearestClusters
    *   returns the k nearest clusters and their squared distances, nearest first
    * @param numClusters
    *   the total number of clusters
    * @return
    *   the selected partitions, nearest first
    */
  def route(
      nearestClusters: Int => (Array[Int], Array[Double]),
      numClusters: Int,
      clusterPartitions: Array[Int],
      strategy: String,
      numProbe: Int,
      minProbe: Int,
      maxProbe: Int,
      epsilon: Double
  ): Array[Int] = {
    var k      = math.min(numClusters, InitialCandidates)
    var result = Option.empty[Array[Int]]
    while (result.isEmpty) {
      val (clusters, squaredDistances) = nearestClusters(k)
      result = select(
        clusters,
        squaredDistances,
        complete = k >= numClusters,
        clusterPartitions,
        strategy,
        numProbe,
        minProbe,
        maxProbe,
        epsilon
      )
      k = math.min(numClusters, k * CandidateGrowth)
    }
    result.getOrElse(Array.emptyIntArray)
  }

  /** Selects partitions from clusters ordered from nearest to farthest.
    *
    * @param clusters
    *   clusters, nearest first
    * @param squaredDistances
    *   squared distance from the query to each of the clusters
    * @param complete
    *   whether the clusters include every cluster
    * @param clusterPartitions
    *   the partition of every cluster
    * @param strategy
    *   `fixed` selects the `numProbe` nearest partitions. `adaptive` selects every partition whose nearest cluster is
    *   within `(1 + epsilon)` times the distance to the nearest cluster, at least `minProbe` and at most `maxProbe`
    * @return
    *   the selected partitions, nearest first, or None when the clusters are not complete and farther clusters could
    *   change the selection
    */
  def select(
      clusters: Array[Int],
      squaredDistances: Array[Double],
      complete: Boolean,
      clusterPartitions: Array[Int],
      strategy: String,
      numProbe: Int,
      minProbe: Int,
      maxProbe: Int,
      epsilon: Double
  ): Option[Array[Int]] = {
    val limit = strategy match {
      case "fixed"    => numProbe
      case "adaptive" => math.max(minProbe, maxProbe)
      case other      => throw new IllegalArgumentException(s"Unknown probe strategy $other.")
    }

    if (clusters.isEmpty) {
      if (complete) Some(Array.emptyIntArray) else None
    } else {
      val threshold = (1.0 + epsilon) * math.sqrt(squaredDistances(0))
      val selected  = mutable.LinkedHashSet.empty[Int]
      var i         = 0
      var done      = false
      while (i < clusters.length && !done) {
        val partition = clusterPartitions(clusters(i))
        if (!selected.contains(partition)) {
          val withinThreshold = math.sqrt(squaredDistances(i)) <= threshold
          if (strategy == "fixed" || selected.size < minProbe || withinThreshold) selected += partition
          else done = true
        }
        done = done || selected.size >= limit
        i += 1
      }
      if (done || complete) Some(selected.toArray) else None
    }
  }

  /** Cluster indices ordered by ascending distance. */
  def sortedClusters(squaredDistances: Array[Double]): Array[Int] = {
    val keys = Array.tabulate(squaredDistances.length) { c =>
      (java.lang.Float.floatToRawIntBits(squaredDistances(c).toFloat).toLong << 32) | (c.toLong & 0xffffffffL)
    }
    java.util.Arrays.sort(keys)
    keys.map(key => (key & 0xffffffffL).toInt)
  }
}
