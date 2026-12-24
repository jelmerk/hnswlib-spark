package com.github.jelmerk.spark.partitioning

import org.scalatest.matchers.should.Matchers._
import org.scalatest.wordspec.AnyWordSpec

class PackingSpec extends AnyWordSpec {

  private def twoGroups(): WeightedGraph = {
    val pairs = for {
      a <- 0 until 16
      b <- a + 1 until 16
    } yield (a, b) -> (if (a / 8 == b / 8) 10L else 1L)
    WeightedGraph.fromPairs(Array.fill(16)(10L), pairs)
  }

  private def line(numClusters: Int): Centroids = Centroids((0 until numClusters).map(i => Array(i.toDouble, 0.0)))

  "Packing.bisect" should {

    "split clusters on a line into contiguous partitions of equal weight" in {
      val assignment = Packing.bisect(line(12), Array.fill(12)(1L), 4, seed = 1L)

      assignment.grouped(3).foreach(group => group.distinct should have size 1)
      assignment.distinct.sorted.toSeq should be(Seq(0, 1, 2, 3))
    }

    "give every partition a cluster when one cluster outweighs the rest" in {
      Packing.bisect(line(4), Array(100L, 1L, 1L, 1L), 4, seed = 1L).distinct.sorted.toSeq should be(Seq(0, 1, 2, 3))
    }

    "support a number of partitions that is not a power of two" in {
      val assignment = Packing.bisect(line(9), Array.fill(9)(1L), 3, seed = 1L)

      assignment.groupBy(identity).values.map(_.length).toSeq should be(Seq(3, 3, 3))
    }
  }

  "Packing.rebalance" should {

    "move clusters out of partitions that exceed the capacity" in {
      val graph      = twoGroups()
      val assignment = Array.fill(16)(0)

      Packing.rebalance(graph, assignment, numPartitions = 2, minLoad = 0L, capacity = 80L)

      Packing.loads(graph.nodeWeights, assignment, 2).toSeq should be(Seq(80L, 80L))
    }

    "move clusters into partitions below the minimum load" in {
      val graph      = twoGroups()
      val assignment = Array.tabulate(16)(c => if (c < 14) 0 else 1)

      Packing.rebalance(graph, assignment, numPartitions = 2, minLoad = 70L, capacity = 90L)

      val loads = Packing.loads(graph.nodeWeights, assignment, 2)
      loads.min should be >= 70L
      loads.max should be <= 90L
    }

    "shrink an overloaded partition when a fuller one cannot shrink" in {
      val graph      = WeightedGraph.fromPairs(Array(60L, 60L, 107L, 5L, 98L, 98L), Map.empty[(Int, Int), Long])
      val assignment = Array(0, 0, 1, 1, 2, 3)

      Packing.rebalance(graph, assignment, numPartitions = 4, minLoad = 95L, capacity = 110L)

      Packing.loads(graph.nodeWeights, assignment, 4)(1) should be(107L)
    }

    "fill underloaded partitions when an overloaded partition cannot shrink" in {
      val graph      = WeightedGraph.fromPairs(Array(100L, 10L, 10L, 10L), Map.empty[(Int, Int), Long])
      val assignment = Array(0, 1, 1, 1)

      Packing.rebalance(graph, assignment, numPartitions = 3, minLoad = 10L, capacity = 60L)

      Packing.loads(graph.nodeWeights, assignment, 3).toSeq should be(Seq(100L, 20L, 10L))
    }
  }

  "Packing.pack" should {

    "put every cluster in the only partition" in {
      Packing.pack(line(4), twoGroups4(), 1, 0L, 100L, 10, 1L).toSeq should be(Seq(0, 0, 0, 0))
    }

    Seq(10, 0).foreach { maxPasses =>
      s"keep every partition between the minimum load and the capacity with $maxPasses refinement passes" in {
        val graph      = twoGroups()
        val centroids  = Centroids((0 until 16).map(c => Array((c % 8).toDouble, (c / 8).toDouble)))
        val assignment = Packing.pack(centroids, graph, 2, 75L, 85L, maxPasses, 1L)

        val loads = Packing.loads(graph.nodeWeights, assignment, 2)
        loads.min should be >= 75L
        loads.max should be <= 85L
      }
    }
  }

  private def twoGroups4(): WeightedGraph = WeightedGraph.fromPairs(Array.fill(4)(1L), Seq((0, 1) -> 1L, (2, 3) -> 1L))
}
