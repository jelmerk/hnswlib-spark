package com.github.jelmerk.spark.partitioning

import java.io.{ByteArrayInputStream, ByteArrayOutputStream}

import scala.util.Random

import com.github.jelmerk.hnswlib.scala.hnsw.HnswIndex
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

  private def nearestTwo(index: CentroidIndex.SearchIndex) = queries.map(CentroidIndex.nearestTwo(index, _))

  "Centroids" should {

    "find the nearest two centroids by comparing with every centroid" in {
      val sorted = Routing.sortedClusters(centroids.squaredDistances(queries.head))

      centroids.nearestTwo(queries.head) should be((sorted(0), sorted(1)))
    }
  }

  "CentroidIndex" should {

    "build an hnsw index when approximate" in {
      hnsw shouldBe a[HnswIndex[_, _, _, _]]
      bruteForce should not be a[HnswIndex[_, _, _, _]]
    }

    "find the same nearest clusters as the centroids with a brute force index" in {
      nearestTwo(bruteForce) should be(queries.map(centroids.nearestTwo))
    }

    "find nearly the same nearest clusters with an HNSW index" in {
      val agreement = nearestTwo(hnsw).zip(queries.map(centroids.nearestTwo)).count { case (a, b) => a == b }

      agreement.toDouble / queries.size should be >= 0.95
    }

    "return the nearest clusters with their distances, nearest first" in {
      Seq(bruteForce, hnsw).foreach { index =>
        val (clusters, distances) = CentroidIndex.nearestClusters(index, queries.head, 10)

        clusters should have length 10
        distances.toSeq should be(distances.sorted.toSeq)
        clusters.indices.foreach { i =>
          distances(i) should be(math.sqrt(centroids.squaredDistances(queries.head)(clusters(i))) +- 1e-9)
        }
      }
    }

    "return the centroid of a cluster" in {
      Seq(bruteForce, hnsw).foreach { index =>
        CentroidIndex.centroid(index, 42).toSeq should be(centroids.centroid(42).toSeq)
      }
    }

    "load an index it saved" in {
      Seq(bruteForce, hnsw).foreach { index =>
        val out = new ByteArrayOutputStream()
        CentroidIndex.save(index, out)
        val loaded = CentroidIndex.load(new ByteArrayInputStream(out.toByteArray))

        loaded.getClass should be(index.getClass)
        nearestTwo(loaded) should be(nearestTwo(index))
      }
    }

    "serialize with kryo and the hnswlib registrator" in {
      val conf       = new SparkConf().set("spark.kryo.registrator", "com.github.jelmerk.spark.HnswLibKryoRegistrator")
      val serializer = new KryoSerializer(conf).newInstance()

      Seq(bruteForce, hnsw).foreach { index =>
        nearestTwo(serializer.deserialize[CentroidIndex.SearchIndex](serializer.serialize(index))) should be(
          nearestTwo(index)
        )
      }
    }

    "return -1 as the second nearest cluster when there is only one cluster" in {
      CentroidIndex.nearestTwo(
        CentroidIndex(Centroids(Seq(Array(1.0, 2.0))), approximate = false),
        Array(0.0, 0.0)
      ) should be(
        (0, -1)
      )
    }

    "reject a vector with different dimensions" in {
      an[IllegalArgumentException] should be thrownBy CentroidIndex.nearestTwo(hnsw, Array(1.0))
    }
  }
}
