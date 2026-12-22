package com.github.jelmerk.spark.partitioning

import org.scalatest.matchers.should.Matchers._
import org.scalatest.wordspec.AnyWordSpec

class WeightedGraphSpec extends AnyWordSpec {

  private val graph = WeightedGraph.fromPairs(Array(1L, 1L, 1L), Seq((0, 1) -> 2L, (1, 2) -> 3L, (0, 2) -> 4L))

  "WeightedGraph.fromPairs" should {

    "add the weights of both directions and drop self loops" in {
      val graph = WeightedGraph.fromPairs(Array(1L, 1L, 1L), Seq((0, 1) -> 2L, (1, 0) -> 3L, (2, 2) -> 7L))

      graph.neighbors.map(_.toSeq).toSeq should be(Seq(Seq(1), Seq(0), Seq.empty))
      graph.edgeWeights.map(_.toSeq).toSeq should be(Seq(Seq(5L), Seq(5L), Seq.empty))
    }
  }

  "WeightedGraph.edgeCut" should {

    "count every edge between partitions once" in {
      graph.edgeCut(Array(0, 0, 1)) should be(7L)
    }
  }

  "WeightedGraph.connections" should {

    "sum the edge weights to each partition and leave out unassigned neighbors" in {
      graph.connections(0, Array(0, 1, -1)).toMap should be(Map(1 -> 2L))
      graph.connections(2, Array(-1, 1, 1)).toMap should be(Map(1 -> 3L))
    }
  }
}
