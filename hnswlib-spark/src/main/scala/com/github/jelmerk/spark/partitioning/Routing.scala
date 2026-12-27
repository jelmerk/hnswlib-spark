package com.github.jelmerk.spark.partitioning

import scala.collection.mutable

/** Selects the partitions a query is sent to, by walking the fine clusters from nearest to farthest. */
private[partitioning] object Routing {

  val Fixed    = "fixed"
  val Adaptive = "adaptive"

  val Strategies: Set[String] = Set(Fixed, Adaptive)

  private val InitialCandidates = 64
  private val CandidateGrowth   = 4

  /** Selects partitions using the clusters nearest to the query, asking for more clusters when the nearest ones do not
    * decide the selection.
    *
    * @param nearestClusters
    *   returns up to k nearest clusters and their distances, nearest first. May miss clusters
    * @param allClusters
    *   returns every cluster and its distance, nearest first
    * @param numClusters
    *   the total number of clusters
    * @return
    *   the selected partitions, nearest first
    */
  def route(
      nearestClusters: Int => (Array[Int], Array[Double]),
      allClusters: () => (Array[Int], Array[Double]),
      numClusters: Int,
      clusterPartitions: Array[Int],
      strategy: String,
      numProbe: Int,
      minProbe: Int,
      maxProbe: Int,
      epsilon: Double
  ): Array[Int] = {
    def attempt(found: (Array[Int], Array[Double])): Option[Array[Int]] = {
      val (clusters, distances) = found
      select(
        clusters,
        distances,
        complete = clusters.length >= numClusters,
        clusterPartitions,
        strategy,
        numProbe,
        minProbe,
        maxProbe,
        epsilon
      )
    }

    var k      = math.min(numClusters, InitialCandidates)
    var result = attempt(nearestClusters(k))
    while (result.isEmpty && k < numClusters) {
      k = math.min(numClusters, k * CandidateGrowth)
      result = attempt(nearestClusters(k))
    }
    result.orElse(attempt(allClusters())).getOrElse(Array.emptyIntArray)
  }

  /** Selects partitions from clusters ordered from nearest to farthest.
    *
    * @param clusters
    *   clusters, nearest first
    * @param distances
    *   distance from the query to each of the clusters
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
      distances: Array[Double],
      complete: Boolean,
      clusterPartitions: Array[Int],
      strategy: String,
      numProbe: Int,
      minProbe: Int,
      maxProbe: Int,
      epsilon: Double
  ): Option[Array[Int]] = {
    val limit = strategy match {
      case Fixed    => numProbe
      case Adaptive => math.max(minProbe, maxProbe)
      case other    => throw new IllegalArgumentException(s"Unknown probe strategy $other.")
    }

    if (clusters.isEmpty) {
      if (complete) Some(Array.emptyIntArray) else None
    } else {
      val threshold = (1.0 + epsilon) * distances(0)
      val selected  = mutable.LinkedHashSet.empty[Int]
      var i         = 0
      var done      = false
      while (i < clusters.length && !done) {
        val partition = clusterPartitions(clusters(i))
        if (strategy == Adaptive && selected.size >= minProbe && distances(i) > threshold) done = true
        else selected += partition
        done = done || selected.size >= limit
        i += 1
      }
      if (done || complete) Some(selected.toArray) else None
    }
  }
}
