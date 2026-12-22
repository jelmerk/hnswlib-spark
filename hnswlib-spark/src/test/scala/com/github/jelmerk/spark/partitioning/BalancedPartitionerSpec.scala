package com.github.jelmerk.spark.partitioning

import java.io.File

import scala.util.Random

import com.github.jelmerk.TestHelpers._
import com.github.jelmerk.hnswlib.scala.doubleEuclideanDistance
import com.github.jelmerk.hnswlib.scala.hnsw.HnswIndex
import com.github.jelmerk.spark.SharedSparkContext
import com.github.jelmerk.spark.knn.hnsw.HnswSimilarity
import org.apache.spark.SparkConf
import org.apache.spark.ml.linalg.{Vector, Vectors}
import org.apache.spark.ml.param.ParamMap
import org.apache.spark.sql.{functions, DataFrame}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.{ArrayType, IntegerType}
import org.scalatest.matchers.should.Matchers._
import org.scalatest.wordspec.AnyWordSpec

class BalancedPartitionerSpec extends AnyWordSpec with SharedSparkContext {

  import spark.implicits._

  override def conf: SparkConf = super.conf
    .set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
    .set("spark.kryo.registrator", "com.github.jelmerk.spark.HnswLibKryoRegistrator")
    .set("spark.speculation", "false")

  private val numItems      = 4000
  private val numBlobs      = 8
  private val numPartitions = 4

  private lazy val vectors: Seq[Array[Double]] = {
    val random  = new Random(42L)
    val centers = Seq.fill(numBlobs)(Array.fill(16)(random.nextGaussian() * 10.0))
    (0 until numItems).map(i => centers(i % numBlobs).map(_ + random.nextGaussian()))
  }

  private lazy val items: DataFrame =
    vectors.zipWithIndex.map { case (v, id) => (id, Vectors.dense(v)) }.toDF("id", "features")

  private val partitioner = new BalancedPartitioner()
    .setNumPartitions(numPartitions)
    .setNumFineClusters(64)
    .setDistanceFunction("euclidean")
    .setSeed(1L)

  private lazy val model = partitioner.fit(items)

  private lazy val indexedModel =
    partitioner.copy(ParamMap.empty).setTwoLevelThreshold(16).setCentroidIndexThreshold(32).fit(items)

  private val capacity = math.ceil(1.05 * numItems / numPartitions)
  private val minLoad  = math.floor(0.95 * numItems / numPartitions)

  private def partitionCounts(assigned: DataFrame): Map[Int, Long] =
    assigned.groupBy("partition").count().as[(Int, Long)].collect().toMap

  "BalancedPartitioner" should {

    Seq(10, 0).foreach { maxPasses =>
      s"assign items to partitions within the balance tolerance with $maxPasses refinement passes" in {
        val fitted = partitioner.copy(ParamMap.empty).setMaxRefinementPasses(maxPasses)
        val counts = partitionCounts(fitted.fit(items).assignItems(items))

        counts.keySet should be((0 until numPartitions).toSet)
        counts.values.max.toDouble should be <= capacity
        counts.values.min.toDouble should be >= minLoad
      }
    }

    "report the number of items in each partition" in {
      val counts = partitionCounts(model.assignItems(items))
      val sizes  = model.partitionSizes().select("partition", "numItems").as[(Int, Long)].collect().toMap

      sizes should be(counts)
    }

    "route queries to the partitions that hold their nearest neighbours" in {
      routingRecall(model) should be >= 0.95
    }

    "compute fine clusters in two levels and find nearest clusters with an index" in {
      indexedModel.centroidIndex shouldBe a[HnswIndex[_, _, _, _]]
      indexedModel.centroidIndex.size should be(64 +- 16)
      partitionCounts(indexedModel.assignItems(items)).values.max.toDouble should be <= capacity
      routingRecall(indexedModel) should be >= 0.95
    }

    "accept float arrays, double arrays and vectors" in {
      val doubles = items.select(col("id"), udf((v: Vector) => v.toArray).apply(col("features")).as("features"))
      val floats  = doubles.select(col("id"), col("features").cast("array<float>").as("features"))

      Seq(items, doubles, floats).foreach { frame =>
        val fitted = partitioner.fit(frame)
        fitted.assignItems(frame).schema("partition").dataType should be(IntegerType)
        fitted.transform(frame).schema("partitions").dataType should be(ArrayType(IntegerType, containsNull = false))
        fitted.transform(frame).where(functions.size(col("partitions")) === 0).count() should be(0L)
      }
    }

    "partition by cosine distance" in {
      val fitted = partitioner.copy(ParamMap.empty).setDistanceFunction("cosine").fit(items)

      partitionCounts(fitted.assignItems(items)).values.max.toDouble should be <= capacity
    }

    "save and load a model" in {
      saveAndLoad(model).centroidIndex.isInstanceOf[HnswIndex[_, _, _, _]] should be(false)
    }

    "save and load a model with a centroid index" in {
      saveAndLoad(indexedModel).centroidIndex shouldBe a[HnswIndex[_, _, _, _]]
    }

    "produce partitions an hnsw index can be built and queried with" in {
      val hnsw = new HnswSimilarity()
        .setIdentifierCol("id")
        .setFeaturesCol("features")
        .setDistanceFunction("euclidean")
        .setNumPartitions(numPartitions)
        .setNumThreads(1)
        .setK(5)
        .setPartitionCol("partition")
        .setQueryPartitionsCol("partitions")

      withResource(hnsw.fit(model.assignItems(items))) { index =>
        val results = index.transform(model.transform(items.where(col("id") < 10)))

        results.where(functions.size(col("prediction")) =!= 5).count() should be(0L)
      }
    }

    "copy items near partition boundaries into neighboring partitions" in {
      val random = new Random(7L)
      val points = (0 until numItems).map(_ => Array.fill(8)(random.nextGaussian()))
      val frame  = points.zipWithIndex.map { case (v, id) => (id, Vectors.dense(v)) }.toDF("id", "features")

      val withoutCopies = partitioner.fit(frame)
      val withCopies    = partitioner.copy(ParamMap.empty).setCopyFactor(1.3).fit(frame)

      val assigned = withCopies.assignItems(frame).select("id", "partition").as[(Int, Int)].collect()
      val perItem  = assigned.groupBy { case (id, _) => id }.map { case (_, rows) => rows.length }

      assigned.length.toDouble / numItems should be(1.3 +- 0.05)
      perItem.size should be(numItems)
      perItem.max should be(2)
      assigned.groupBy { case (_, partition) => partition }.values.map(_.length).max.toDouble should be <= math.ceil(
        1.05 * numItems / numPartitions * 1.3
      )
      routingRecall(withCopies, frame, points) should be > routingRecall(withoutCopies, frame, points)

      val stored = withCopies
        .partitionSizes()
        .select(col("partition"), col("numItems") + col("numCopies"))
        .as[(Int, Long)]
        .collect()
        .toMap
      stored should be(assigned.groupBy { case (_, partition) => partition }.map { case (p, rows) =>
        p -> rows.length.toLong
      })

      saveAndLoad(withCopies, frame).copies.thresholds.toSeq should be(withCopies.copies.thresholds.toSeq)
    }

    "fail when numPartitions is not set" in {
      val exception = intercept[IllegalArgumentException](new BalancedPartitioner().fit(items))
      exception.getMessage should be("numPartitions must be set.")
    }

    "fail when the features column has an unsupported type" in {
      val exception = intercept[IllegalArgumentException](partitioner.fit(items.select(col("id").as("features"))))
      exception.getMessage should be("Features column features must be a float array, double array or vector.")
    }
  }

  private def routingRecall(
      fitted: BalancedPartitionerModel,
      frame: DataFrame = items,
      points: Seq[Array[Double]] = vectors
  ): Double = {
    val partitionsOf = fitted
      .assignItems(frame)
      .select("id", "partition")
      .as[(Int, Int)]
      .collect()
      .groupBy { case (id, _) => id }
      .map { case (id, rows) => id -> rows.map { case (_, partition) => partition }.toSet }

    val routed = fitted
      .copy(ParamMap.empty)
      .setProbeStrategy("fixed")
      .setNumProbe(1)
      .transform(frame.where(col("id") < 200))
      .select("id", "partitions")
      .as[(Int, Seq[Int])]
      .collect()

    val recalls = routed.map { case (id, partitions) =>
      val query      = points(id)
      val neighbours = points.indices.sortBy(i => doubleEuclideanDistance(points(i), query)).take(10)
      neighbours.count(n => partitionsOf(n).exists(partitions.contains)).toDouble / neighbours.size
    }
    recalls.sum / recalls.length
  }

  private def saveAndLoad(fitted: BalancedPartitionerModel, frame: DataFrame = items): BalancedPartitionerModel =
    withTempFolder { folder =>
      val path  = new File(folder, "model").getCanonicalPath
      val saved = fitted.copy(ParamMap.empty).setNumProbe(2).setProbeStrategy("fixed")
      saved.write.overwrite().save(path)

      val loaded = BalancedPartitionerModel.load(path)

      loaded.uid should be(saved.uid)
      loaded.numPartitions should be(numPartitions)
      loaded.getNumProbe should be(2)
      loaded.getProbeStrategy should be("fixed")
      loaded.transform(frame).select("partitions").as[Seq[Int]].collect() should be(
        saved.transform(frame).select("partitions").as[Seq[Int]].collect()
      )
      loaded.assignItems(frame).select("partition").as[Int].collect() should be(
        saved.assignItems(frame).select("partition").as[Int].collect()
      )
      loaded
    }
}
