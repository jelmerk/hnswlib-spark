package com.github.jelmerk.spark.partitioning

import scala.util.Random

/** Restreaming linear deterministic greedy graph partitioning (Nishimura & Ugander 2013).
  *
  * Every pass streams over the nodes in the same random order into empty partitions. Each node goes to the partition
  * that maximises the weight of its edges to the nodes in that partition, discounted by how full the partition is,
  * among the partitions it would not push over the capacity. When every partition would go over, it goes to the least
  * loaded one. Nodes not yet streamed in a pass count in the partition the previous pass gave them. Without an initial
  * assignment the first pass is plain linear deterministic greedy partitioning, in which those nodes count in no
  * partition.
  */
private[spark] object Reldg {

  /** @param graph
    *   the graph to partition
    * @param numPartitions
    *   the number of partitions
    * @param capacity
    *   the maximum total node weight of a partition
    * @param maxPasses
    *   the maximum number of passes. Partitioning stops earlier when a pass changes no assignment
    * @param seed
    *   seed for the order in which the nodes are streamed
    * @param initial
    *   the assignment to refine
    * @return
    *   the partition of each node, from the pass with the lowest edge cut within the capacity. Without such a pass it
    *   is the initial assignment if there is one, and the last pass otherwise
    */
  def partition(
      graph: WeightedGraph,
      numPartitions: Int,
      capacity: Long,
      maxPasses: Int,
      seed: Long,
      initial: Option[Array[Int]] = None
  ): Array[Int] = {
    if (initial.isEmpty && maxPasses < 1) {
      throw new IllegalArgumentException("Partitioning without an initial assignment needs at least one pass.")
    }

    val order      = new Random(seed).shuffle(graph.nodeWeights.indices.toVector)
    val assignment = initial.map(_.clone()).getOrElse(Array.fill(graph.numNodes)(-1))
    val fits       = initial.filter { start =>
      val loads = new Array[Long](numPartitions)
      start.indices.foreach(v => if (start(v) >= 0) loads(start(v)) += graph.nodeWeights(v))
      loads.forall(_ <= capacity)
    }
    var best      = fits.map(_.clone())
    var bestCut   = fits.fold(Long.MaxValue)(graph.edgeCut)
    var pass      = 0
    var converged = false

    while (pass < maxPasses && !converged) {
      val previous = assignment.clone()
      val loads    = new Array[Long](numPartitions)

      order.foreach { v =>
        val weight      = graph.nodeWeights(v)
        val connections = graph.connections(v, assignment)
        var target      = -1
        var bestScore   = Double.NegativeInfinity
        var p           = 0
        while (p < numPartitions) {
          if (loads(p) + weight <= capacity) {
            val score      = connections.getOrElse(p, 0L) * (1.0 - loads(p).toDouble / capacity)
            val comparison = java.lang.Double.compare(score, bestScore)
            if (comparison > 0 || (comparison == 0 && loads(p) < loads(target))) {
              bestScore = score
              target = p
            }
          }
          p += 1
        }
        if (target < 0) target = loads.indices.foldLeft(0)((min, i) => if (loads(i) < loads(min)) i else min)

        assignment(v) = target
        loads(target) += weight
      }

      val cut = graph.edgeCut(assignment)
      if (cut < bestCut && loads.forall(_ <= capacity)) {
        bestCut = cut
        best = Some(assignment.clone())
      }
      converged = java.util.Arrays.equals(previous, assignment)
      pass += 1
    }

    best.getOrElse(assignment)
  }
}
