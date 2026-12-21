package com.github.jelmerk.spark.partitioning

import java.io.{ByteArrayInputStream, ByteArrayOutputStream, ObjectInput, ObjectOutput}

import com.github.jelmerk.hnswlib.scala.{Item, ObjectSerializer}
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

/** HNSW index over the cluster centroids, ordered by squared euclidean distance. */
private[partitioning] object CentroidIndex {

  type Index = HnswIndex[Int, Array[Double], CentroidItem, Double]

  private val M              = 16
  private val Ef             = 128
  private val EfConstruction = 200

  def build(centroids: Centroids): Array[Byte] = {
    val index: Index = HnswIndex[Int, Array[Double], CentroidItem, Double](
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
    index.addAll(
      (0 until centroids.numClusters).map(c => CentroidItem(c, centroids.centroid(c))),
      numThreads = Runtime.getRuntime.availableProcessors()
    )

    val out = new ByteArrayOutputStream()
    index.save(out)
    out.toByteArray
  }

  def load(bytes: Array[Byte]): Index =
    HnswIndex.loadFromInputStream[Int, Array[Double], CentroidItem, Double](new ByteArrayInputStream(bytes))

  /** The k nearest clusters to the vector and their squared distances, nearest first. */
  def nearest(index: Index, vector: Array[Double], k: Int): (Array[Int], Array[Double]) = {
    val results = index.findNearest(vector, k).sortBy(_.distance())
    (results.map(_.item().id).toArray, results.map(_.distance()).toArray)
  }
}
