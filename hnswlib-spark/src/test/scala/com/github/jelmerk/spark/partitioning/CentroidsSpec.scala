package com.github.jelmerk.spark.partitioning

import java.io.{ByteArrayInputStream, ByteArrayOutputStream, ObjectInputStream, ObjectOutputStream}

import scala.util.Random

import org.scalatest.matchers.should.Matchers._
import org.scalatest.wordspec.AnyWordSpec

class CentroidsSpec extends AnyWordSpec {

  private val random = new Random(1L)

  private val exact   = Centroids((0 until 500).map(_ => Array.fill(8)(random.nextGaussian())))
  private val indexed = exact.withIndex()
  private val queries = (0 until 200).map(_ => Array.fill(8)(random.nextGaussian()))

  "Centroids" should {

    "find the nearest two centroids by comparing with every centroid" in {
      val distances = exact.squaredDistances(queries.head)
      val sorted    = Routing.sortedClusters(distances)

      exact.nearestTwo(queries.head) should be((sorted(0), sorted(1)))
    }

    "find nearly the same nearest centroids with an index" in {
      val agreement = queries.count(q => indexed.nearestTwo(q) == exact.nearestTwo(q)).toDouble / queries.size

      indexed.hasIndex should be(true)
      agreement should be >= 0.95
    }

    "return the nearest clusters with their distances, nearest first" in {
      Seq(exact, indexed).foreach { centroids =>
        val (clusters, distances) = centroids.nearestClusters(queries.head, 10)

        clusters should have length 10
        distances.toSeq should be(distances.sorted.toSeq)
        clusters.indices.foreach { i =>
          distances(i) should be(exact.squaredDistances(queries.head)(clusters(i)) +- 1e-9)
        }
      }
    }

    "keep the index when serialized" in {
      val out = new ByteArrayOutputStream()
      new ObjectOutputStream(out).writeObject(indexed)
      val copy = new ObjectInputStream(new ByteArrayInputStream(out.toByteArray)).readObject().asInstanceOf[Centroids]

      copy.hasIndex should be(true)
      queries.map(copy.nearestTwo) should be(queries.map(indexed.nearestTwo))
    }

    "reject a vector with different dimensions" in {
      an[IllegalArgumentException] should be thrownBy indexed.nearestTwo(Array(1.0))
    }
  }
}
