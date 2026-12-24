package com.github.jelmerk.spark.partitioning

import java.io.{ByteArrayInputStream, ByteArrayOutputStream}

import scala.util.Random

import com.github.jelmerk.hnswlib.scala.Index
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

  private def nearestTwo(index: Index[Int, Array[Double], CentroidItem, Double]) =
    queries.map(q => index.findNearest(q, 2).map(_.item().id))

  private val exactNearestTwo = queries.map(q => {
    val distances = centroids.squaredDistances(q)
    distances.indices.sortBy(distances(_)).take(2)
  })

  "Centroids" should {

    "find the nearest centroid by comparing with every centroid" in {
      queries.map(centroids.nearest) should be(exactNearestTwo.map(_.head))
    }
  }

  "CentroidIndex" should {

    "build an hnsw index when approximate" in {
      hnsw shouldBe a[HnswIndex[_, _, _, _]]
      bruteForce should not be a[HnswIndex[_, _, _, _]]
    }

    "find the same nearest clusters as the centroids with a brute force index" in {
      nearestTwo(bruteForce) should be(exactNearestTwo)
    }

    "find nearly the same nearest clusters with an HNSW index" in {
      val agreement = nearestTwo(hnsw).zip(exactNearestTwo).count { case (a, b) => a == b }

      agreement.toDouble / queries.size should be >= 0.95
    }

    "return euclidean distances, nearest first" in {
      Seq(bruteForce, hnsw).foreach { index =>
        val results = index.findNearest(queries.head, 10)

        results.map(_.distance()) should be(results.map(_.distance()).sorted)
        results.foreach { result =>
          result.distance() should be(math.sqrt(centroids.squaredDistances(queries.head)(result.item().id)) +- 1e-9)
        }
      }
    }

    "hold the centroid of each cluster" in {
      Seq(bruteForce, hnsw).foreach { index =>
        index(42).vector.toSeq should be(centroids.centroid(42).toSeq)
      }
    }

    "load back an index it saved" in {
      Seq(bruteForce, hnsw).foreach { index =>
        val out = new ByteArrayOutputStream()
        index.save(out)
        val loaded =
          Index.loadFromInputStream[Int, Array[Double], CentroidItem, Double](new ByteArrayInputStream(out.toByteArray))

        loaded.getClass should be(index.getClass)
        nearestTwo(loaded) should be(nearestTwo(index))
      }
    }

    "serialize with kryo and the hnswlib registrator" in {
      val conf       = new SparkConf().set("spark.kryo.registrator", "com.github.jelmerk.spark.HnswLibKryoRegistrator")
      val serializer = new KryoSerializer(conf).newInstance()

      Seq(bruteForce, hnsw).foreach { index =>
        nearestTwo(
          serializer.deserialize[Index[Int, Array[Double], CentroidItem, Double]](serializer.serialize(index))
        ) should be(
          nearestTwo(index)
        )
      }
    }
  }
}
