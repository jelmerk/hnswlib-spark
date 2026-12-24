package com.github.jelmerk.spark.partitioning

import scala.collection.mutable

import org.scalatest.matchers.should.Matchers._
import org.scalatest.wordspec.AnyWordSpec

class RoutingSpec extends AnyWordSpec {

  private val distances         = Array(1.0, 1.1, 1.2, 3.0, 1.01)
  private val clusterPartitions = Array(0, 1, 2, 3, 0)

  private def route(
      strategy: String,
      numProbe: Int = 4,
      minProbe: Int = 1,
      maxProbe: Int = 8,
      epsilon: Double = 0.1
  ) = {
    val sorted = distances.indices.sortBy(distances(_)).toArray
    Routing
      .route(
        _ => (sorted, sorted.map(distances(_))),
        () => (sorted, sorted.map(distances(_))),
        distances.length,
        clusterPartitions,
        strategy,
        numProbe,
        minProbe,
        maxProbe,
        epsilon
      )
      .toSeq
  }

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

    "ask for more clusters until the nearest ones decide the selection" in {
      val numClusters = 200
      val partitions  = Array.tabulate(numClusters)(c => if (c < 100) 0 else 1)
      val requested   = mutable.ArrayBuffer.empty[Int]

      val selected = Routing.route(
        k => {
          requested += k
          (Array.range(0, k), Array.tabulate(k)(_.toDouble))
        },
        () => fail("searched every cluster"),
        numClusters,
        partitions,
        "fixed",
        numProbe = 2,
        minProbe = 1,
        maxProbe = 8,
        epsilon = 0.1
      )

      selected.toSeq should be(Seq(0, 1))
      requested.toSeq should be(Seq(64, 200))
    }

    "search every cluster when the nearest clusters miss some" in {
      val sorted = distances.indices.sortBy(distances(_)).toArray
      val missed = sorted.filterNot(_ == 3)

      Routing
        .route(
          _ => (missed, missed.map(distances(_))),
          () => (sorted, sorted.map(distances(_))),
          distances.length,
          clusterPartitions,
          "fixed",
          numProbe = 4,
          minProbe = 1,
          maxProbe = 8,
          epsilon = 0.1
        )
        .toSeq should be(Seq(0, 1, 2, 3))
    }
  }

  "Routing.select" should {

    "not decide while farther clusters could still be selected" in {
      Routing.select(
        Array(0, 4),
        Array(1.0, 1.01),
        complete = false,
        clusterPartitions,
        "fixed",
        2,
        1,
        8,
        0.1
      ) should be(
        None
      )
    }

    "decide when the farther clusters beyond epsilon belong to a selected partition" in {
      Routing
        .select(Array(0, 1, 2), Array(1.0, 1.5, 1.6), complete = false, Array(0, 0, 0), "adaptive", 4, 1, 8, 0.1)
        .map(_.toSeq) should be(Some(Seq(0)))
    }

    "decide when the farther clusters are beyond epsilon" in {
      Routing
        .select(Array(0, 1, 2), Array(1.0, 1.1, 1.2), complete = false, clusterPartitions, "adaptive", 4, 1, 8, 0.15)
        .map(_.toSeq) should be(Some(Seq(0, 1)))
    }
  }

}
