package com.github.jelmerk.spark.partitioning

import scala.collection.mutable
import scala.util.Random

/** Undirected weighted graph of fine clusters.
  *
  * @param nodeWeights
  *   number of items in each cluster
  * @param neighbors
  *   for each cluster the clusters it shares an edge with
  * @param edgeWeights
  *   for each cluster the weights of the edges in `neighbors`
  */
private[partitioning] final class ClusterGraph(
    val nodeWeights: Array[Long],
    val neighbors: Array[Array[Int]],
    val edgeWeights: Array[Array[Long]]
) {
  def numNodes: Int = nodeWeights.length
}

private[partitioning] object ClusterGraph {

  /** Builds the graph from directed pair counts. The weight of an edge is the sum of the counts in both directions. */
  def apply(nodeWeights: Array[Long], pairCounts: Iterable[((Int, Int), Long)]): ClusterGraph = {
    val adjacency = Array.fill(nodeWeights.length)(mutable.HashMap.empty[Int, Long])
    pairCounts.foreach { case ((a, b), count) =>
      if (a != b) {
        adjacency(a).update(b, adjacency(a).getOrElse(b, 0L) + count)
        adjacency(b).update(a, adjacency(b).getOrElse(a, 0L) + count)
      }
    }
    val sorted = adjacency.map(_.toArray.sortBy(_._1))
    new ClusterGraph(nodeWeights, sorted.map(_.map(_._1)), sorted.map(_.map(_._2)))
  }
}

/** Packs clusters into balanced partitions while keeping the weight of edges between partitions low. */
private[partitioning] object Packing {

  val Refinements: Set[String] = Set("fm", "reldg", "none")

  private val PowerIterations = 25

  def pack(
      centroids: Centroids,
      graph: ClusterGraph,
      numPartitions: Int,
      capacity: Long,
      refinement: String,
      maxPasses: Int,
      seed: Long
  ): Array[Int] = {
    val assignment = bisect(centroids, graph.nodeWeights, numPartitions, seed)
    rebalance(graph, assignment, numPartitions, capacity)
    refinement match {
      case "fm"    => refineFm(graph, assignment, numPartitions, capacity, maxPasses)
      case "reldg" => refineReldg(graph, assignment, numPartitions, capacity, maxPasses, seed)
      case "none"  => ()
      case other   => throw new IllegalArgumentException(s"Unknown refinement $other.")
    }
    assignment
  }

  /** Total weight of the edges between clusters in different partitions. */
  def edgeCut(graph: ClusterGraph, assignment: Array[Int]): Long = {
    var cut = 0L
    var v   = 0
    while (v < graph.numNodes) {
      val neighbors = graph.neighbors(v)
      var i         = 0
      while (i < neighbors.length) {
        val u = neighbors(i)
        if (u > v && assignment(u) != assignment(v)) cut += graph.edgeWeights(v)(i)
        i += 1
      }
      v += 1
    }
    cut
  }

  def maxLoad(partitionLoads: Array[Long]): Long = partitionLoads.foldLeft(0L)(math.max)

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
        var cumulative = 0.0
        var split      = 1
        var bestError  = Double.MaxValue
        var i          = 1
        while (i < sorted.length) {
          cumulative += weights(sorted(i - 1)).toDouble
          val error = math.abs(cumulative - target)
          if (error < bestError) {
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

  /** Moves clusters out of partitions that exceed the capacity, choosing the moves that add the least edge cut. */
  def rebalance(graph: ClusterGraph, assignment: Array[Int], numPartitions: Int, capacity: Long): Unit = {
    val partitionLoads = loads(graph.nodeWeights, assignment, numPartitions)
    var stuck          = false

    while (!stuck && partitionLoads.exists(_ > capacity)) {
      val from        = argMax(partitionLoads)
      val leastLoaded = argMin(partitionLoads)
      var bestCluster = -1
      var bestTarget  = -1
      var bestGain    = Long.MinValue
      var bestWeight  = Long.MaxValue
      var c           = 0
      while (c < graph.numNodes) {
        val weight = graph.nodeWeights(c)
        if (assignment(c) == from && weight > 0) {
          val conn    = connections(graph, assignment, c)
          val ownConn = conn.getOrElse(from, 0L)
          (conn.keySet + leastLoaded).foreach { target =>
            if (target != from && partitionLoads(target) + weight <= capacity) {
              val gain = conn.getOrElse(target, 0L) - ownConn
              if (gain > bestGain || (gain == bestGain && weight < bestWeight)) {
                bestCluster = c
                bestTarget = target
                bestGain = gain
                bestWeight = weight
              }
            }
          }
        }
        c += 1
      }

      if (bestCluster < 0) {
        stuck = true
      } else {
        partitionLoads(from) -= bestWeight
        partitionLoads(bestTarget) += bestWeight
        assignment(bestCluster) = bestTarget
      }
    }
  }

  /** k-way Fiduccia–Mattheyses refinement that only makes moves keeping every partition within the capacity. */
  def refineFm(
      graph: ClusterGraph,
      assignment: Array[Int],
      numPartitions: Int,
      capacity: Long,
      maxPasses: Int
  ): Unit = {
    val partitionLoads = loads(graph.nodeWeights, assignment, numPartitions)
    var pass           = 0
    var improving      = true
    while (pass < maxPasses && improving) {
      val cutBefore = edgeCut(graph, assignment)
      val gain      = fmPass(graph, assignment, partitionLoads, capacity)
      improving = gain > 0 && gain >= cutBefore * 0.001
      pass += 1
    }
  }

  private def fmPass(graph: ClusterGraph, assignment: Array[Int], partitionLoads: Array[Long], capacity: Long): Long = {
    val locked = new Array[Boolean](graph.numNodes)
    val queue  = mutable.PriorityQueue.empty[(Long, Int)](Ordering.by[(Long, Int), Long](_._1))

    def bestMove(v: Int): Option[(Int, Long)] = {
      val weight  = graph.nodeWeights(v)
      val own     = assignment(v)
      val conn    = connections(graph, assignment, v)
      val ownConn = conn.getOrElse(own, 0L)
      conn.iterator
        .filter { case (target, _) => target != own && partitionLoads(target) + weight <= capacity }
        .map { case (target, weightToTarget) => target -> (weightToTarget - ownConn) }
        .reduceOption((a, b) => if (b._2 > a._2) b else a)
    }

    (0 until graph.numNodes).foreach(v => bestMove(v).foreach { case (_, gain) => queue.enqueue((gain, v)) })

    val moves           = mutable.ArrayBuffer.empty[(Int, Int)]
    val maxNonImproving = math.max(50, graph.numNodes / 100)
    var cumulative      = 0L
    var best            = 0L
    var bestLength      = 0
    var sinceBest       = 0

    while (queue.nonEmpty && sinceBest < maxNonImproving) {
      val (queuedGain, v) = queue.dequeue()
      if (!locked(v)) {
        bestMove(v).foreach { case (target, gain) =>
          if (gain == queuedGain) {
            val from   = assignment(v)
            val weight = graph.nodeWeights(v)
            assignment(v) = target
            partitionLoads(from) -= weight
            partitionLoads(target) += weight
            locked(v) = true
            moves += ((v, from))
            cumulative += gain
            if (cumulative > best) {
              best = cumulative
              bestLength = moves.size
              sinceBest = 0
            } else {
              sinceBest += 1
            }
            graph.neighbors(v).foreach { u =>
              if (!locked(u)) bestMove(u).foreach { case (_, g) => queue.enqueue((g, u)) }
            }
          } else {
            queue.enqueue((gain, v))
          }
        }
      }
    }

    var i = moves.size - 1
    while (i >= bestLength) {
      val (v, from) = moves(i)
      val weight    = graph.nodeWeights(v)
      partitionLoads(assignment(v)) -= weight
      partitionLoads(from) += weight
      assignment(v) = from
      i -= 1
    }

    best
  }

  /** Restreaming linear deterministic greedy (Nishimura & Ugander 2013). Every pass streams over the clusters in the
    * same random order into empty partitions. Each cluster goes to the partition that maximises its edge weight to the
    * clusters in that partition, discounted by how full the partition is. Clusters not yet streamed in a pass count in
    * the partition the previous pass gave them. The assignment with the lowest edge cut within the capacity is kept.
    */
  def refineReldg(
      graph: ClusterGraph,
      assignment: Array[Int],
      numPartitions: Int,
      capacity: Long,
      maxPasses: Int,
      seed: Long
  ): Unit = {
    val order     = new Random(seed).shuffle(graph.nodeWeights.indices.toVector)
    var best      = assignment.clone()
    var bestCut   = edgeCut(graph, assignment)
    var pass      = 0
    var converged = false

    while (pass < maxPasses && !converged) {
      val previous       = assignment.clone()
      val partitionLoads = new Array[Long](numPartitions)

      order.foreach { v =>
        val weight    = graph.nodeWeights(v)
        val conn      = connections(graph, assignment, v)
        var target    = -1
        var bestScore = Double.NegativeInfinity
        var p         = 0
        while (p < numPartitions) {
          if (partitionLoads(p) + weight <= capacity) {
            val score      = conn.getOrElse(p, 0L) * (1.0 - partitionLoads(p).toDouble / capacity)
            val comparison = java.lang.Double.compare(score, bestScore)
            if (comparison > 0 || (comparison == 0 && partitionLoads(p) < partitionLoads(target))) {
              bestScore = score
              target = p
            }
          }
          p += 1
        }
        if (target < 0) target = argMin(partitionLoads)

        assignment(v) = target
        partitionLoads(target) += weight
      }

      val cut = edgeCut(graph, assignment)
      if (cut < bestCut && maxLoad(partitionLoads) <= capacity) {
        bestCut = cut
        best = assignment.clone()
      }
      converged = java.util.Arrays.equals(previous, assignment)
      pass += 1
    }

    System.arraycopy(best, 0, assignment, 0, assignment.length)
  }

  private def argMax(values: Array[Long]): Int =
    values.indices.foldLeft(0)((best, i) => if (values(i) > values(best)) i else best)

  private def argMin(values: Array[Long]): Int =
    values.indices.foldLeft(0)((best, i) => if (values(i) < values(best)) i else best)

  private def connections(graph: ClusterGraph, assignment: Array[Int], v: Int): mutable.HashMap[Int, Long] = {
    val result    = mutable.HashMap.empty[Int, Long]
    val neighbors = graph.neighbors(v)
    var i         = 0
    while (i < neighbors.length) {
      val partition = assignment(neighbors(i))
      result.update(partition, result.getOrElse(partition, 0L) + graph.edgeWeights(v)(i))
      i += 1
    }
    result
  }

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
      val norm = math.sqrt(Centroids.dot(next, next))
      if (norm > 0.0) direction = next.map(_ / norm) else converged = true
      iteration += 1
    }
    direction
  }
}
