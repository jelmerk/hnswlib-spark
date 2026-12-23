package com.github.jelmerk.spark.partitioning

import scala.util.Random

import com.github.jelmerk.hnswlib.util.VectorUtils
import org.apache.spark.ml.clustering.KMeans
import org.apache.spark.ml.linalg.Vectors
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.SparkSession

/** Computes the fine clusters on a sample of the items.
  *
  * Up to `twoLevelThreshold` clusters are computed with Spark's k-means. Above it, the sample is first clustered into
  * about the square root of the number of clusters with Spark's k-means, and each of those coarse clusters is then
  * clustered in memory into a share of the fine clusters proportional to its size.
  */
private[partitioning] object FineClustering {

  private val MaxPointsPerCluster = 200

  final case class Settings(
      numClusters: Int,
      spherical: Boolean,
      seed: Long,
      maxIter: Int,
      tol: Double,
      twoLevelThreshold: Int
  )

  def fit(sparkSession: SparkSession, sample: RDD[Array[Double]], settings: Settings): Seq[Array[Double]] = {
    val points = if (settings.spherical) sample.filter(v => VectorUtils.magnitude(v) > 0.0) else sample
    if (settings.spherical && points.isEmpty()) {
      throw new IllegalArgumentException("Every sampled vector is zero, which has no direction to cluster on.")
    }

    val centers =
      if (settings.numClusters == 1) Seq(mean(points))
      else if (settings.numClusters <= settings.twoLevelThreshold)
        kMeans(sparkSession, points, settings.numClusters, settings)
      else twoLevel(sparkSession, points, settings)

    if (settings.spherical) centers.map(Centroids.normalize) else centers
  }

  private def twoLevel(
      sparkSession: SparkSession,
      points: RDD[Array[Double]],
      settings: Settings
  ): Seq[Array[Double]] = {
    val numCoarse          = math.max(2, math.ceil(math.sqrt(settings.numClusters.toDouble)).toInt)
    val coarse             = Centroids(kMeans(sparkSession, points, numCoarse, settings))
    val broadcastCentroids = points.sparkContext.broadcast(coarse)

    try {
      val coarseSizes = points.map(v => broadcastCentroids.value.nearest(v)).countByValue().toMap
      val total       = coarseSizes.values.sum.toDouble

      val allocation = coarseSizes.map { case (cluster, size) =>
        cluster -> math.max(1, math.round(settings.numClusters * size / total).toInt)
      }
      val keepProbability = coarseSizes.map { case (cluster, size) =>
        cluster -> math.min(1.0, allocation(cluster).toDouble * MaxPointsPerCluster / size)
      }

      val seed      = settings.seed
      val spherical = settings.spherical
      val maxIter   = settings.maxIter
      val tol       = settings.tol

      points
        .mapPartitionsWithIndex { (index, it) =>
          val random = new Random(seed + index)
          it.zipWithIndex.flatMap { case (v, position) =>
            val cluster = broadcastCentroids.value.nearest(v)
            if (random.nextDouble() < keepProbability(cluster)) Iterator(cluster -> ((index, position), v))
            else Iterator.empty
          }
        }
        .groupByKey(math.max(1, math.min(numCoarse, points.getNumPartitions)))
        .flatMap { case (cluster, members) =>
          LocalKMeans.fit(
            members.toIndexedSeq.sortBy(_._1).map(_._2),
            allocation(cluster),
            maxIter,
            tol,
            spherical,
            new Random(seed + cluster)
          )
        }
        .collect()
        .toSeq
    } finally {
      broadcastCentroids.destroy()
    }
  }

  private def kMeans(
      sparkSession: SparkSession,
      points: RDD[Array[Double]],
      k: Int,
      settings: Settings
  ): Seq[Array[Double]] = {
    val frame = sparkSession.createDataFrame(points.map(v => Tuple1(Vectors.dense(v)))).toDF("features")
    new KMeans()
      .setK(k)
      .setSeed(settings.seed)
      .setMaxIter(settings.maxIter)
      .setTol(settings.tol)
      .setDistanceMeasure(if (settings.spherical) "cosine" else "euclidean")
      .setFeaturesCol("features")
      .fit(frame)
      .clusterCenters
      .map(_.toArray)
      .toSeq
  }

  private def mean(points: RDD[Array[Double]]): Array[Double] = {
    val (sum, count) = points.treeAggregate((Array.emptyDoubleArray, 0L))(
      { case ((acc, n), v) => (Centroids.addInPlace(acc, v), n + 1) },
      { case ((a, n), (b, m)) => (Centroids.addInPlace(a, b), n + m) }
    )
    if (count == 0) sum else sum.map(_ / count)
  }
}
