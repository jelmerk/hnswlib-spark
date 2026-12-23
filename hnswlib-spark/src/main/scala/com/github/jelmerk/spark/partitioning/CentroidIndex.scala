package com.github.jelmerk.spark.partitioning

import com.github.jelmerk.hnswlib.scala.{doubleEuclideanDistance, Index, Item}
import com.github.jelmerk.hnswlib.scala.bruteforce.BruteForceIndex
import com.github.jelmerk.hnswlib.scala.hnsw.HnswIndex
import org.apache.spark.broadcast.Broadcast
import org.apache.spark.sql.SparkSession

private[partitioning] final case class CentroidItem(id: Int, vector: Array[Double]) extends Item[Int, Array[Double]] {
  override def dimensions: Int = vector.length
}

/** A centroid index that is broadcast at most once, however many models share it. */
private[partitioning] final class SharedCentroidIndex(val index: Index[Int, Array[Double], CentroidItem, Double]) {

  lazy val broadcast: Broadcast[Index[Int, Array[Double], CentroidItem, Double]] =
    SparkSession.active.sparkContext.broadcast(index)
}

/** Builds brute force and HNSW indices over the cluster centroids, searched by euclidean distance. */
private[partitioning] object CentroidIndex {

  private val M              = 16
  private val Ef             = 128
  private val EfConstruction = 200

  /** Builds an HNSW index when `approximate` is true, and a brute force index otherwise. */
  def apply(centroids: Centroids, approximate: Boolean): Index[Int, Array[Double], CentroidItem, Double] = {
    val items = (0 until centroids.numClusters).map(c => CentroidItem(c, centroids.centroid(c)))

    if (approximate) {
      val hnsw = HnswIndex[Int, Array[Double], CentroidItem, Double](
        centroids.dimensions,
        doubleEuclideanDistance,
        centroids.numClusters,
        M,
        Ef,
        EfConstruction,
        removeEnabled = false
      )
      hnsw.addAll(items, numThreads = Runtime.getRuntime.availableProcessors())
      hnsw
    } else {
      val bruteForce = BruteForceIndex[Int, Array[Double], CentroidItem, Double](
        centroids.dimensions,
        doubleEuclideanDistance
      )
      bruteForce.addAll(items)
      bruteForce
    }
  }
}
