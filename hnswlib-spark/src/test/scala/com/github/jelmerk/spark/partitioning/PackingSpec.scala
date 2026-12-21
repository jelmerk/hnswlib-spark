package com.github.jelmerk.spark.partitioning

import org.scalatest.matchers.should.Matchers._
import org.scalatest.wordspec.AnyWordSpec

class PackingSpec extends AnyWordSpec {

  private def twoGroups(): ClusterGraph = {
    val pairs = for {
      a <- 0 until 16
      b <- a + 1 until 16
    } yield (a, b) -> (if (a / 8 == b / 8) 10L else 1L)
    ClusterGraph(Array.fill(16)(10L), pairs)
  }

  private def line(numClusters: Int): Centroids = Centroids((0 until numClusters).map(i => Array(i.toDouble, 0.0)))

  "ClusterGraph" should {

    "add the counts of both directions and drop self loops" in {
      val graph = ClusterGraph(Array(1L, 1L, 1L), Seq((0, 1) -> 2L, (1, 0) -> 3L, (2, 2) -> 7L))

      graph.neighbors.map(_.toSeq).toSeq should be(Seq(Seq(1), Seq(0), Seq.empty))
      graph.edgeWeights.map(_.toSeq).toSeq should be(Seq(Seq(5L), Seq(5L), Seq.empty))
    }
  }

  "Packing.edgeCut" should {

    "count every edge between partitions once" in {
      val graph = ClusterGraph(Array(1L, 1L, 1L), Seq((0, 1) -> 2L, (1, 2) -> 3L, (0, 2) -> 4L))

      Packing.edgeCut(graph, Array(0, 0, 1)) should be(7L)
    }
  }

  "Packing.bisect" should {

    "split clusters on a line into contiguous partitions of equal weight" in {
      val assignment = Packing.bisect(line(12), Array.fill(12)(1L), 4, seed = 1L)

      assignment.grouped(3).foreach(group => group.distinct should have size 1)
      assignment.distinct.sorted.toSeq should be(Seq(0, 1, 2, 3))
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
  }

  "Packing.refineFm" should {

    "find the cut between two groups and stay within the capacity" in {
      val graph      = twoGroups()
      val assignment = Array.tabulate(16)(_ % 2)

      Packing.refineFm(graph, assignment, numPartitions = 2, minLoad = 0L, capacity = 90L, maxPasses = 10)

      Packing.edgeCut(graph, assignment) should be(64L)
      Packing.loads(graph.nodeWeights, assignment, 2).max should be <= 90L
    }

    "not take a partition below the minimum load" in {
      val graph      = twoGroups()
      val assignment = Array.tabulate(16)(c => if (c < 9) 0 else 1)

      Packing.refineFm(graph, assignment, numPartitions = 2, minLoad = 70L, capacity = 100L, maxPasses = 10)

      Packing.loads(graph.nodeWeights, assignment, 2).min should be >= 70L
    }
  }

  "Packing.refineReldg" should {

    "find the cut between two groups and stay within the capacity" in {
      val graph      = twoGroups()
      val assignment = Array.tabulate(16)(_ % 2)

      Packing.refineReldg(graph, assignment, numPartitions = 2, capacity = 90L, maxPasses = 10, seed = 1L)

      Packing.edgeCut(graph, assignment) should be(64L)
      Packing.loads(graph.nodeWeights, assignment, 2).max should be <= 90L
    }
  }

  "Packing.pack" should {

    "put every cluster in the only partition" in {
      Packing.pack(line(4), twoGroups4(), 1, 0L, 100L, "fm", 10, 1L).toSeq should be(Seq(0, 0, 0, 0))
    }

    Packing.Refinements.foreach { refinement =>
      s"keep every partition between the minimum load and the capacity with refinement $refinement" in {
        val graph      = twoGroups()
        val centroids  = Centroids((0 until 16).map(c => Array((c % 8).toDouble, (c / 8).toDouble)))
        val assignment = Packing.pack(centroids, graph, 2, 75L, 85L, refinement, 10, 1L)

        val loads = Packing.loads(graph.nodeWeights, assignment, 2)
        loads.min should be >= 75L
        loads.max should be <= 85L
      }
    }

    "reject an unknown refinement" in {
      an[IllegalArgumentException] should be thrownBy Packing.pack(line(4), twoGroups4(), 2, 0L, 100L, "other", 10, 1L)
    }
  }

  private def twoGroups4(): ClusterGraph = ClusterGraph(Array.fill(4)(1L), Seq((0, 1) -> 1L, (2, 3) -> 1L))
}
