package com.github.jelmerk.spark.partitioning

import java.io.{ByteArrayInputStream, ByteArrayOutputStream, ObjectInput, ObjectOutput}

import com.github.jelmerk.hnswlib.scala.{Index, Item, ObjectSerializer}
import com.github.jelmerk.hnswlib.scala.bruteforce.BruteForceIndex
import com.github.jelmerk.hnswlib.scala.hnsw.HnswIndex

private[partitioning] final case class CentroidItem(id: Int, vector: Array[Double]) extends Item[Int, Array[Double]] {
  override def dimensions: Int = vector.length
}

private[partitioning] object SquaredEuclideanDistance
    extends ((Array[Double], Array[Double]) => Double)
    with Serializable {
  override def apply(a: Array[Double], b: Array[Double]): Double = {
    var sum = 0.0
    var i   = 0
    while (i < a.length) {
      val d = a(i) - b(i)
      sum += d * d
      i += 1
    }
    sum
  }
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

/** Finds the clusters nearest to a vector by squared euclidean distance, with a brute force or HNSW index over the
  * cluster centroids.
  *
  * @param centroids
  *   the cluster centroids
  * @param bytes
  *   the serialized index, as produced by [[CentroidIndex.build]]
  */
private[partitioning] final class CentroidIndex(val centroids: Centroids, val bytes: Array[Byte]) extends Serializable {

  @transient private lazy val index: CentroidIndex.SearchIndex = CentroidIndex.load(bytes)

  def numClusters: Int = centroids.numClusters

  def approximate: Boolean = bytes.headOption.contains(CentroidIndex.Hnsw)

  /** The k nearest clusters to the vector and their squared distances, nearest first. */
  def nearestClusters(vector: Array[Double], k: Int): (Array[Int], Array[Double]) = {
    if (vector.length != centroids.dimensions) {
      throw new IllegalArgumentException(
        s"Vector has ${vector.length} dimensions but the partitioner was fitted on ${centroids.dimensions} dimensions."
      )
    }
    val results = index.findNearest(vector, k).sortBy(_.distance())
    (results.map(_.item().id).toArray, results.map(_.distance()).toArray)
  }

  /** The nearest and second nearest cluster. The second nearest is -1 when there is only one cluster. */
  def nearestTwo(vector: Array[Double]): (Int, Int) = {
    val (clusters, _) = nearestClusters(vector, 2)
    (clusters(0), if (clusters.length > 1) clusters(1) else -1)
  }

  def nearest(vector: Array[Double]): Int = nearestClusters(vector, 1)._1(0)
}

private[partitioning] object CentroidIndex {

  type SearchIndex = Index[Int, Array[Double], CentroidItem, Double]

  private[partitioning] val BruteForce: Byte = 0
  private[partitioning] val Hnsw: Byte       = 1

  private val M              = 16
  private val Ef             = 128
  private val EfConstruction = 200

  /** Builds an HNSW index when `approximate` is true, and a brute force index otherwise. */
  def apply(centroids: Centroids, approximate: Boolean): CentroidIndex =
    new CentroidIndex(centroids, build(centroids, approximate))

  def build(centroids: Centroids, approximate: Boolean): Array[Byte] = {
    val items = (0 until centroids.numClusters).map(c => CentroidItem(c, centroids.centroid(c)))

    val (kind, index) =
      if (approximate) {
        val hnsw = HnswIndex[Int, Array[Double], CentroidItem, Double](
          centroids.dimensions,
          SquaredEuclideanDistance,
          centroids.numClusters,
          M,
          Ef,
          EfConstruction,
          removeEnabled = false,
          CentroidIdSerializer,
          CentroidItemSerializer
        )
        hnsw.addAll(items, numThreads = Runtime.getRuntime.availableProcessors())
        (Hnsw, hnsw: SearchIndex)
      } else {
        val bruteForce = BruteForceIndex[Int, Array[Double], CentroidItem, Double](
          centroids.dimensions,
          SquaredEuclideanDistance
        )
        bruteForce.addAll(items)
        (BruteForce, bruteForce: SearchIndex)
      }

    val out = new ByteArrayOutputStream()
    out.write(kind.toInt)
    index.save(out)
    out.toByteArray
  }

  private def load(bytes: Array[Byte]): SearchIndex = {
    val in = new ByteArrayInputStream(bytes)
    in.read().toByte match {
      case Hnsw       => HnswIndex.loadFromInputStream[Int, Array[Double], CentroidItem, Double](in)
      case BruteForce => BruteForceIndex.loadFromInputStream[Int, Array[Double], CentroidItem, Double](in)
      case other      => throw new IllegalArgumentException(s"Unknown centroid index kind $other.")
    }
  }
}
