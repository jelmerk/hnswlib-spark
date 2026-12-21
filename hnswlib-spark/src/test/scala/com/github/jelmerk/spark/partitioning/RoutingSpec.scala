package com.github.jelmerk.spark.partitioning

import org.scalatest.matchers.should.Matchers._
import org.scalatest.wordspec.AnyWordSpec

class RoutingSpec extends AnyWordSpec {

  private val squaredDistances  = Array(1.0, 1.21, 1.44, 9.0, 1.0201)
  private val clusterPartitions = Array(0, 1, 2, 3, 0)

  private def route(strategy: String, numProbe: Int = 4, minProbe: Int = 1, maxProbe: Int = 8, epsilon: Double = 0.1) =
    Routing.route(squaredDistances, clusterPartitions, strategy, numProbe, minProbe, maxProbe, epsilon).toSeq

  "Routing.route" should {

    "select the nearest partitions with the fixed strategy" in {
      route("fixed", numProbe = 2) should be(Seq(0, 1))
    }

    "select every partition that has clusters when numProbe exceeds the number of partitions" in {
      route("fixed", numProbe = 10) should be(Seq(0, 1, 2, 3))
    }

    "select the partitions within epsilon with the adaptive strategy" in {
      route("adaptive", epsilon = 0.15) should be(Seq(0, 1))
    }

    "select at least minProbe partitions with the adaptive strategy" in {
      route("adaptive", minProbe = 3, epsilon = 0.0) should be(Seq(0, 1, 2))
    }

    "select at most maxProbe partitions with the adaptive strategy" in {
      route("adaptive", maxProbe = 1, epsilon = 10.0) should be(Seq(0))
    }

    "reject an unknown strategy" in {
      an[IllegalArgumentException] should be thrownBy route("other")
    }
  }
}
