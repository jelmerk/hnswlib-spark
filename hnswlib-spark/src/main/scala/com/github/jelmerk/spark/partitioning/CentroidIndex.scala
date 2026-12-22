package com.github.jelmerk.spark.partitioning

import java.io.{InputStream, ObjectInput, ObjectOutput, OutputStream}

import com.github.jelmerk.hnswlib.scala.{doubleEuclideanDistance, Index, Item, ObjectSerializer}
import com.github.jelmerk.hnswlib.scala.bruteforce.BruteForceIndex
import com.github.jelmerk.hnswlib.scala.hnsw.HnswIndex

private[partitioning] final case class CentroidItem(id: Int, vector: Array[Double]) extends Item[Int, Array[Double]] {
  override def dimensions: Int = vector.length
}

private[partitioning] object CentroidIdSerializer extends ObjectSerializer[Int] {
  override def write(item: Int, out: ObjectOutput): Unit = out.writeInt(item)
  override def read(in: ObjectInput): Int                = in.readInt()
}

private[partitioning] object CentroidItemSerializer extends ObjectSerializer[CentroidItem] {
  override def write(item: CentroidItem, out: ObjectOutput): Unit = {
    out.writeInt(item.id)
    out.writeInt(item.vector.length)
    item.vector.foreach(out.writeDouble)
  }

  override def read(in: ObjectInput): CentroidItem = {
    val id     = in.readInt()
    val vector = Array.fill(in.readInt())(in.readDouble())
    CentroidItem(id, vector)
  }
}

/** Brute force and HNSW indices over the cluster centroids, searched by euclidean distance. */
private[partitioning] object CentroidIndex {

  type SearchIndex = Index[Int, Array[Double], CentroidItem, Double]

  private val BruteForce = 0
  private val Hnsw       = 1

  private val M              = 16
  private val Ef             = 128
  private val EfConstruction = 200

  /** Builds an HNSW index when `approximate` is true, and a brute force index otherwise. */
  def apply(centroids: Centroids, approximate: Boolean): SearchIndex = {
    val items = (0 until centroids.numClusters).map(c => CentroidItem(c, centroids.centroid(c)))

    if (approximate) {
      val hnsw = HnswIndex[Int, Array[Double], CentroidItem, Double](
        centroids.dimensions,
        doubleEuclideanDistance,
        centroids.numClusters,
        M,
        Ef,
        EfConstruction,
        removeEnabled = false,
        CentroidIdSerializer,
        CentroidItemSerializer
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

  def centroid(index: SearchIndex, cluster: Int): Array[Double] =
    index
      .get(cluster)
      .map(_.vector)
      .getOrElse(throw new IllegalArgumentException(s"Cluster $cluster does not exist."))

  /** The k nearest clusters to the vector and their distances, nearest first. */
  def nearestClusters(index: SearchIndex, vector: Array[Double], k: Int): (Array[Int], Array[Double]) = {
    val dimensions = centroid(index, 0).length
    if (vector.length != dimensions) {
      throw new IllegalArgumentException(
        s"Vector has ${vector.length} dimensions but the partitioner was fitted on $dimensions dimensions."
      )
    }
    val results = index.findNearest(vector, k).sortBy(_.distance())
    (results.map(_.item().id).toArray, results.map(_.distance()).toArray)
  }

  /** The nearest and second nearest cluster. The second nearest is -1 when there is only one cluster. */
  def nearestTwo(index: SearchIndex, vector: Array[Double]): (Int, Int) = {
    val (clusters, _) = nearestClusters(index, vector, 2)
    (clusters(0), if (clusters.length > 1) clusters(1) else -1)
  }

  def nearest(index: SearchIndex, vector: Array[Double]): Int = nearestClusters(index, vector, 1)._1(0)

  /** Writes the kind of index followed by the index to the stream, and closes it. */
  def save(index: SearchIndex, out: OutputStream): Unit = {
    out.write(index match {
      case _: HnswIndex[_, _, _, _] => Hnsw
      case _                        => BruteForce
    })
    index.save(out)
  }

  /** Reads an index written by [[CentroidIndex.save]]. */
  def load(in: InputStream): SearchIndex = in.read() match {
    case Hnsw       => HnswIndex.loadFromInputStream[Int, Array[Double], CentroidItem, Double](in)
    case BruteForce => BruteForceIndex.loadFromInputStream[Int, Array[Double], CentroidItem, Double](in)
    case other      => throw new IllegalArgumentException(s"Unknown centroid index kind $other.")
  }
}
