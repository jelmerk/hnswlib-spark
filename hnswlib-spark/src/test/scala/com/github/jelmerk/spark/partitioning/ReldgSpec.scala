package com.github.jelmerk.spark.partitioning

import org.scalatest.matchers.should.Matchers._
import org.scalatest.wordspec.AnyWordSpec

class ReldgSpec extends AnyWordSpec {

  private val twoGroups: WeightedGraph = {
    val pairs = for {
      a <- 0 until 16
      b <- a + 1 until 16
    } yield (a, b) -> (if (a / 8 == b / 8) 10L else 1L)
    WeightedGraph.fromPairs(Array.fill(16)(10L), pairs)
  }

  private val interleaved = Array.tabulate(16)(_ % 2)

  private def loads(assignment: Array[Int]) = Packing.loads(twoGroups.nodeWeights, assignment, 2)

  "Reldg.partition" should {

    "find the cut between two groups when refining an assignment, and stay within the capacity" in {
      val assignment = Reldg.partition(twoGroups, 2, 90L, maxPasses = 10, seed = 1L, Some(interleaved))

      twoGroups.edgeCut(assignment) should be(64L)
      loads(assignment).max should be <= 90L
    }

    "find the cut between two groups without an initial assignment" in {
      val assignment = Reldg.partition(twoGroups, 2, 90L, maxPasses = 10, seed = 1L)

      twoGroups.edgeCut(assignment) should be(64L)
      loads(assignment).max should be <= 90L
    }

    "replace an initial assignment that exceeds the capacity with one that fits" in {
      val allInOne = Array.fill(16)(0)

      loads(Reldg.partition(twoGroups, 2, 80L, 10, 1L, Some(allInOne))).max should be <= 80L
    }

    "leave the initial assignment unchanged without passes" in {
      Reldg.partition(twoGroups, 2, 90L, maxPasses = 0, seed = 1L, Some(interleaved)).toSeq should be(interleaved.toSeq)
    }

    "not change the initial assignment it refines" in {
      val initial = interleaved.clone()
      Reldg.partition(twoGroups, 2, 90L, maxPasses = 10, seed = 1L, Some(initial))

      initial.toSeq should be(interleaved.toSeq)
    }

    "require a pass without an initial assignment" in {
      an[IllegalArgumentException] should be thrownBy Reldg.partition(twoGroups, 2, 90L, maxPasses = 0, seed = 1L)
    }
  }
}
