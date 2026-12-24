package com.github.jelmerk.spark.partitioning

import scala.collection.mutable
import scala.util.Random

import com.github.jelmerk.hnswlib.util.VectorUtils

/** Packs clusters into balanced partitions while keeping the weight of edges between partitions low. */
private[partitioning] object Packing {

  private val PowerIterations = 25

  def pack(
      centroids: Centroids,
      graph: WeightedGraph,
      numPartitions: Int,
      minLoad: Long,
      capacity: Long,
      maxPasses: Int,
      seed: Long
  ): Array[Int] = {
    val packed = bisect(centroids, graph.nodeWeights, numPartitions, seed)
    rebalance(graph, packed, numPartitions, minLoad, capacity)
    val refined = Reldg.partition(graph, numPartitions, capacity, maxPasses, seed, Some(packed))
    rebalance(graph, refined, numPartitions, minLoad, capacity)
    refined
  }

  def maxLoad(partitionLoads: Array[Long]): Long = partitionLoads.foldLeft(0L)(math.max)

  def minLoad(partitionLoads: Array[Long]): Long = partitionLoads.foldLeft(Long.MaxValue)(math.min)

  def loads(weights: Array[Long], assignment: Array[Int], numPartitions: Int): Array[Long] = {
    val result = new Array[Long](numPartitions)
    assignment.indices.foreach(c => result(assignment(c)) += weights(c))
    result
  }

  /** Recursively splits the clusters along their weighted principal axis, in proportion to the number of partitions on
    * each side.
    */
  def bisect(centroids: Centroids, weights: Array[Long], numPartitions: Int, seed: Long): Array[Int] = {
    val assignment = new Array[Int](centroids.numClusters)
    val random     = new Random(seed)

    def recurse(clusters: Array[Int], firstPartition: Int, parts: Int): Unit =
      if (parts == 1 || clusters.length <= 1) {
        clusters.foreach(assignment(_) = firstPartition)
      } else {
        val leftParts   = parts / 2
        val direction   = principalDirection(centroids, weights, clusters, random)
        val projections = clusters.map(c => project(centroids, c, direction))
        val sorted      = clusters.indices.sortBy(projections(_)).map(clusters(_)).toArray

        val total      = sorted.map(weights(_).toDouble).sum
        val target     = total * leftParts / parts
        val lastSplit  = sorted.length - (parts - leftParts)
        var cumulative = 0.0
        var split      = math.min(leftParts, lastSplit)
        var bestError  = Double.MaxValue
        var i          = 1
        while (i <= lastSplit) {
          cumulative += weights(sorted(i - 1)).toDouble
          val error = math.abs(cumulative - target)
          if (i >= leftParts && error < bestError) {
            bestError = error
            split = i
          }
          i += 1
        }

        recurse(sorted.take(split), firstPartition, leftParts)
        recurse(sorted.drop(split), firstPartition + leftParts, parts - leftParts)
      }

    recurse(Array.range(0, centroids.numClusters), 0, numPartitions)
    assignment
  }

  /** Moves clusters out of partitions that exceed the capacity and into partitions below the minimum load, choosing the
    * moves that add the least edge cut. A move never takes a partition above the capacity or below the minimum load.
    */
  def rebalance(
      graph: WeightedGraph,
      assignment: Array[Int],
      numPartitions: Int,
      minLoad: Long,
      capacity: Long
  ): Unit = {
    val partitionLoads = loads(graph.nodeWeights, assignment, numPartitions)
    var stuck          = false

    while (!stuck && partitionLoads.exists(load => load > capacity || load < minLoad)) {
      val leastLoaded = argMin(partitionLoads)

      def shrink(overloaded: Int) =
        bestRebalanceMove(
          graph,
          assignment,
          c => assignment(c) == overloaded && partitionLoads(overloaded) - graph.nodeWeights(c) >= minLoad
        ) { (c, conn) =>
          (conn.keys.toSet + leastLoaded).filter(target =>
            target != overloaded && partitionLoads(target) + graph.nodeWeights(c) <= capacity
          )
        }

      def grow(underloaded: Int) =
        bestRebalanceMove(
          graph,
          assignment,
          c =>
            assignment(c) != underloaded &&
              partitionLoads(assignment(c)) - graph.nodeWeights(c) >= minLoad &&
              partitionLoads(underloaded) + graph.nodeWeights(c) <= capacity
        )((_, _) => Set(underloaded))

      val byLoad     = partitionLoads.indices.sortBy(p => -partitionLoads(p))
      val shrinkable = byLoad.iterator.filter(p => partitionLoads(p) > capacity).map(shrink)
      val growable   = byLoad.reverseIterator.filter(p => partitionLoads(p) < minLoad).map(grow)
      val move       = (shrinkable ++ growable).collectFirst { case Some(found) => found }

      move match {
        case Some((cluster, target)) =>
          val weight = graph.nodeWeights(cluster)
          partitionLoads(assignment(cluster)) -= weight
          partitionLoads(target) += weight
          assignment(cluster) = target
        case None => stuck = true
      }
    }
  }

  private def bestRebalanceMove(graph: WeightedGraph, assignment: Array[Int], movable: Int => Boolean)(
      targets: (Int, mutable.HashMap[Int, Long]) => Set[Int]
  ): Option[(Int, Int)] = {
    var best       = Option.empty[(Int, Int)]
    var bestGain   = Long.MinValue
    var bestWeight = Long.MaxValue
    var c          = 0
    while (c < graph.numNodes) {
      val weight = graph.nodeWeights(c)
      if (weight > 0 && movable(c)) {
        val conn    = graph.connections(c, assignment)
        val ownConn = conn.getOrElse(assignment(c), 0L)
        targets(c, conn).foreach { target =>
          val gain = conn.getOrElse(target, 0L) - ownConn
          if (gain > bestGain || (gain == bestGain && weight < bestWeight)) {
            best = Some(c -> target)
            bestGain = gain
            bestWeight = weight
          }
        }
      }
      c += 1
    }
    best
  }

  private def argMin(values: Array[Long]): Int =
    values.indices.foldLeft(0)((best, i) => if (values(i) < values(best)) i else best)

  private def project(centroids: Centroids, cluster: Int, direction: Array[Double]): Double = {
    val offset = cluster * centroids.dimensions
    var sum    = 0.0
    var i      = 0
    while (i < centroids.dimensions) {
      sum += centroids.values(offset + i) * direction(i)
      i += 1
    }
    sum
  }

  private def principalDirection(
      centroids: Centroids,
      weights: Array[Long],
      clusters: Array[Int],
      random: Random
  ): Array[Double] = {
    val dimensions  = centroids.dimensions
    val mean        = new Array[Double](dimensions)
    var totalWeight = 0.0
    clusters.foreach { c =>
      val w      = weights(c) + 1.0
      val offset = c * dimensions
      var i      = 0
      while (i < dimensions) {
        mean(i) += w * centroids.values(offset + i)
        i += 1
      }
      totalWeight += w
    }
    var i = 0
    while (i < dimensions) {
      mean(i) /= totalWeight
      i += 1
    }

    var direction = Centroids.normalize(Array.fill(dimensions)(random.nextGaussian()))
    var iteration = 0
    var converged = false
    while (iteration < PowerIterations && !converged) {
      val meanProjection = Centroids.dot(mean, direction)
      val next           = new Array[Double](dimensions)
      clusters.foreach { c =>
        val w          = weights(c) + 1.0
        val projection = w * (project(centroids, c, direction) - meanProjection)
        val offset     = c * dimensions
        var j          = 0
        while (j < dimensions) {
          next(j) += projection * (centroids.values(offset + j) - mean(j))
          j += 1
        }
      }
      val norm = VectorUtils.magnitude(next)
      if (norm > 0.0) direction = next.map(_ / norm) else converged = true
      iteration += 1
    }
    direction
  }
}
