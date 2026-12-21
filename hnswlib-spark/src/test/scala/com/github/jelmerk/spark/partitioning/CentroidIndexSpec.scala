package com.github.jelmerk.spark.partitioning

import java.io.{ByteArrayInputStream, ByteArrayOutputStream, ObjectInputStream, ObjectOutputStream}

import scala.util.Random

import org.apache.spark.SparkConf
import org.apache.spark.serializer.KryoSerializer
import org.scalatest.matchers.should.Matchers._
import org.scalatest.wordspec.AnyWordSpec

class CentroidIndexSpec extends AnyWordSpec {

  private val random = new Random(1L)

  private val centroids  = Centroids((0 until 500).map(_ => Array.fill(8)(random.nextGaussian())))
  private val bruteForce = CentroidIndex(centroids, approximate = false)
  private val hnsw       = CentroidIndex(centroids, approximate = true)
  private val queries    = (0 until 200).map(_ => Array.fill(8)(random.nextGaussian()))

  "Centroids" should {

    "find the nearest two centroids by comparing with every centroid" in {
      val sorted = Routing.sortedClusters(centroids.squaredDistances(queries.head))

      centroids.nearestTwo(queries.head) should be((sorted(0), sorted(1)))
    }
  }

  "CentroidIndex" should {

    "find the same nearest clusters as the centroids with a brute force index" in {
      bruteForce.approximate should be(false)
      queries.map(bruteForce.nearestTwo) should be(queries.map(centroids.nearestTwo))
    }

    "find nearly the same nearest clusters with an HNSW index" in {
      val agreement = queries.count(q => hnsw.nearestTwo(q) == centroids.nearestTwo(q)).toDouble / queries.size

      hnsw.approximate should be(true)
      agreement should be >= 0.95
    }

    "return the nearest clusters with their distances, nearest first" in {
      Seq(bruteForce, hnsw).foreach { index =>
        val (clusters, distances) = index.nearestClusters(queries.head, 10)

        clusters should have length 10
        distances.toSeq should be(distances.sorted.toSeq)
        clusters.indices.foreach { i =>
          distances(i) should be(centroids.squaredDistances(queries.head)(clusters(i)) +- 1e-9)
        }
      }
    }

    "keep the index when serialized" in {
      Seq(bruteForce, hnsw).foreach { index =>
        val out = new ByteArrayOutputStream()
        new ObjectOutputStream(out).writeObject(index)
        val copy =
          new ObjectInputStream(new ByteArrayInputStream(out.toByteArray)).readObject().asInstanceOf[CentroidIndex]

        copy.approximate should be(index.approximate)
        queries.map(copy.nearestTwo) should be(queries.map(index.nearestTwo))
      }
    }

    "keep the index when serialized with kryo without the hnswlib registrator" in {
      val serializer = new KryoSerializer(new SparkConf()).newInstance()

      Seq(bruteForce, hnsw).foreach { index =>
        val copy = serializer.deserialize[CentroidIndex](serializer.serialize(index))

        copy.approximate should be(index.approximate)
        queries.map(copy.nearestTwo) should be(queries.map(index.nearestTwo))
      }
    }

    "return -1 as the second nearest cluster when there is only one cluster" in {
      CentroidIndex(Centroids(Seq(Array(1.0, 2.0))), approximate = false).nearestTwo(Array(0.0, 0.0)) should be((0, -1))
    }

    "reject a vector with different dimensions" in {
      an[IllegalArgumentException] should be thrownBy hnsw.nearestTwo(Array(1.0))
    }
  }
}
