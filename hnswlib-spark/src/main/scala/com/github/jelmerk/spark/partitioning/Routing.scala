package com.github.jelmerk.spark.partitioning

import scala.collection.mutable

/** Selects the partitions a query is sent to, by walking the fine clusters from nearest to farthest. */
private[partitioning] object Routing {

  val Strategies: Set[String] = Set("fixed", "adaptive")

  /** @param squaredDistances
    *   squared distance from the query to every cluster centroid
    * @param clusterPartitions
    *   the partition of every cluster
    * @param strategy
    *   `fixed` selects the `numProbe` nearest partitions. `adaptive` selects every partition whose nearest cluster is
    *   within `(1 + epsilon)` times the distance to the nearest cluster, at least `minProbe` and at most `maxProbe`
    * @return
    *   the selected partitions, nearest first
    */
  def route(
      squaredDistances: Array[Double],
      clusterPartitions: Array[Int],
      strategy: String,
      numProbe: Int,
      minProbe: Int,
      maxProbe: Int,
      epsilon: Double
  ): Array[Int] = {
    val order = sortedClusters(squaredDistances)

    val limit = strategy match {
      case "fixed"    => numProbe
      case "adaptive" => math.max(minProbe, maxProbe)
      case other      => throw new IllegalArgumentException(s"Unknown probe strategy $other.")
    }
    val threshold = (1.0 + epsilon) * math.sqrt(squaredDistances(order(0)))

    val selected = mutable.LinkedHashSet.empty[Int]
    var i        = 0
    var done     = false
    while (i < order.length && !done) {
      val cluster   = order(i)
      val partition = clusterPartitions(cluster)
      if (!selected.contains(partition)) {
        val withinThreshold = math.sqrt(squaredDistances(cluster)) <= threshold
        if (strategy == "fixed" || selected.size < minProbe || withinThreshold) selected += partition
        else done = true
      }
      done = done || selected.size >= limit
      i += 1
    }
    selected.toArray
  }

  private def sortedClusters(squaredDistances: Array[Double]): Array[Int] = {
    val keys = Array.tabulate(squaredDistances.length) { c =>
      (java.lang.Float.floatToRawIntBits(squaredDistances(c).toFloat).toLong << 32) | (c.toLong & 0xffffffffL)
    }
    java.util.Arrays.sort(keys)
    keys.map(key => (key & 0xffffffffL).toInt)
  }
}
