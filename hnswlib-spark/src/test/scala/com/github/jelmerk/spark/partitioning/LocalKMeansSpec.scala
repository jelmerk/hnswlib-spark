package com.github.jelmerk.spark.partitioning

import scala.util.Random

import com.github.jelmerk.hnswlib.scala.doubleEuclideanDistance
import com.github.jelmerk.hnswlib.util.VectorUtils
import org.scalatest.matchers.should.Matchers._
import org.scalatest.wordspec.AnyWordSpec

class LocalKMeansSpec extends AnyWordSpec {

  private val centers = Seq(Array(0.0, 0.0), Array(100.0, 0.0), Array(0.0, 100.0))

  private val points: IndexedSeq[Array[Double]] = {
    val random = new Random(1L)
    (0 until 300).map(i => centers(i % 3).map(_ + random.nextGaussian()))
  }

  "LocalKMeans.fit" should {

    "find well separated clusters" in {
      val found = LocalKMeans.fit(points, 3, maxIter = 20, tol = 1e-4, spherical = false, new Random(1L))

      found should have size 3
      centers.foreach { center =>
        found.map(doubleEuclideanDistance(_, center)).min should be < 1.0
      }
    }

    "return the points when there are no more points than clusters" in {
      LocalKMeans.fit(points.take(2), 3, 20, 1e-4, spherical = false, new Random(1L)).map(_.toSeq) should be(
        points.take(2).map(_.toSeq)
      )
    }

    "return unit length centroids when spherical" in {
      val found = LocalKMeans.fit(points.map(Centroids.normalize), 2, 20, 1e-4, spherical = true, new Random(1L))

      found.foreach(c => VectorUtils.magnitude(c) should be(1.0 +- 1e-9))
    }
  }
}
