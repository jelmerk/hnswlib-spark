package com.github.jelmerk.spark.partitioning

import scala.collection.mutable

/** Undirected graph with weighted nodes and weighted edges.
  *
  * @param nodeWeights
  *   the weight of each node
  * @param neighbors
  *   for each node the nodes it shares an edge with
  * @param edgeWeights
  *   for each node the weights of the edges in `neighbors`
  */
private[spark] final class WeightedGraph(
    val nodeWeights: Array[Long],
    val neighbors: Array[Array[Int]],
    val edgeWeights: Array[Array[Long]]
) {
  def numNodes: Int = nodeWeights.length

  /** Total weight of the edges between nodes in different partitions. */
  def edgeCut(assignment: Array[Int]): Long = {
    var cut = 0L
    var v   = 0
    while (v < numNodes) {
      val adjacent = neighbors(v)
      var i        = 0
      while (i < adjacent.length) {
        val u = adjacent(i)
        if (u > v && assignment(u) != assignment(v)) cut += edgeWeights(v)(i)
        i += 1
      }
      v += 1
    }
    cut
  }

  /** Total weight of the edges from the node to each partition. Neighbors assigned to partition -1 are left out. */
  def connections(node: Int, assignment: Array[Int]): mutable.HashMap[Int, Long] = {
    val result   = mutable.HashMap.empty[Int, Long]
    val adjacent = neighbors(node)
    var i        = 0
    while (i < adjacent.length) {
      val partition = assignment(adjacent(i))
      if (partition >= 0) result.update(partition, result.getOrElse(partition, 0L) + edgeWeights(node)(i))
      i += 1
    }
    result
  }
}

private[spark] object WeightedGraph {

  /** Builds the graph from directed pair weights. The weight of an edge is the sum of the weights in both directions.
    * Pairs of a node with itself are left out.
    */
  def fromPairs(nodeWeights: Array[Long], pairWeights: Iterable[((Int, Int), Long)]): WeightedGraph = {
    val adjacency = Array.fill(nodeWeights.length)(mutable.HashMap.empty[Int, Long])
    pairWeights.foreach { case ((a, b), weight) =>
      if (a != b) {
        adjacency(a).update(b, adjacency(a).getOrElse(b, 0L) + weight)
        adjacency(b).update(a, adjacency(b).getOrElse(a, 0L) + weight)
      }
    }
    val sorted = adjacency.map(_.toArray.sortBy(_._1))
    new WeightedGraph(nodeWeights, sorted.map(_.map(_._1)), sorted.map(_.map(_._2)))
  }
}
