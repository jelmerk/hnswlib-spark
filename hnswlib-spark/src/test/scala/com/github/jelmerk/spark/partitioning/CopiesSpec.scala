package com.github.jelmerk.spark.partitioning

import org.scalatest.matchers.should.Matchers._
import org.scalatest.wordspec.AnyWordSpec

class CopiesSpec extends AnyWordSpec {

  private val centroids = Centroids(Seq(Array(0.0, 0.0), Array(2.0, 0.0), Array(0.0, 2.0)))
  private val index     = CentroidIndex(centroids, approximate = false)
  private val item      = Array(0.5, 0.1)

  "Copies.candidate" should {

    "prefer a cluster in a different direction than the item's own cluster over a nearer one" in {
      val (own, copy) = Copies.candidate(index, Array(0, 1, 2), item)

      own should be(0)
      copy.map { case (partition, _) => partition } should be(Some(2))
      copy.map { case (_, ratio) => ratio }.getOrElse(0.0) should be(
        math.sqrt(0.25 + 1.9 * 1.9) / math.sqrt(0.25 + 0.01) +- 1e-9
      )
    }

    "have no candidate when every nearby cluster is in the item's own partition" in {
      Copies.candidate(index, Array(0, 0, 0), item) should be((0, None))
    }
  }

  "Copies.bin" should {

    "put a ratio in the bin whose edge is the first at or above it" in {
      Copies.bin(0.9) should be(Some(0))
      Copies.bin(1.0015) should be(Some(2))
      Copies.binEdge(1) should be < 1.0015
      Copies.binEdge(2) should be >= 1.0015
    }

    "leave out ratios above 10" in {
      Copies.bin(10.5) should be(None)
    }
  }

  "Copies.plan" should {

    val candidates = (1 to 10).map(i => (Some((1, 1.0 + i / 10.0)), 200.0))

    "copy the share of the items the copy factor asks for" in {
      val plan = Copies.plan(candidates, Array(1000L, 1000L), numItems = 2000L, copyFactor = 1.3, capacity = 2000L)

      plan.thresholds(1) should be(1.3 +- 1e-9)
      plan.numCopies(1) should be(600L)
    }

    "copy fewer items into a partition that would otherwise exceed the capacity" in {
      val plan = Copies.plan(candidates, Array(1000L, 1000L), numItems = 2000L, copyFactor = 1.3, capacity = 1400L)

      plan.thresholds(1) should be(1.2 +- 1e-9)
      plan.numCopies(1) should be(400L)
    }

    "count each candidate as often as its weight" in {
      val weighted = Seq((Some((1, 1.1)), 1.0), (Some((1, 1.2)), 1.0), (Some((1, 1.3)), 300.0), (Some((1, 1.4)), 300.0))
      val plan     = Copies.plan(weighted, Array(1000L, 1000L), numItems = 2000L, copyFactor = 1.15, capacity = 2000L)

      plan.thresholds(1) should be(1.3 +- 1e-9)
      plan.numCopies(1) should be(302L)
    }

    "copy nothing with a copy factor of one" in {
      val plan = Copies.plan(candidates, Array(1000L, 1000L), numItems = 2000L, copyFactor = 1.0, capacity = 2000L)

      plan.thresholds.toSeq should be(Seq(0.0, 0.0))
      plan.numCopies.toSeq should be(Seq(0L, 0L))
    }
  }
}
