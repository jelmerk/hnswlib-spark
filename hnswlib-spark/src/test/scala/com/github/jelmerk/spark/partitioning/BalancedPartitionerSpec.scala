package com.github.jelmerk.spark.partitioning

import java.io.File

import scala.util.Random

import com.github.jelmerk.TestHelpers._
import com.github.jelmerk.hnswlib.scala.doubleEuclideanDistance
import com.github.jelmerk.hnswlib.scala.hnsw.HnswIndex
import com.github.jelmerk.spark.SharedSparkContext
import com.github.jelmerk.spark.knn.hnsw.{HnswSimilarity, HnswSimilarityModel}
import com.github.jelmerk.spark.quantization.ScalarQuantizer
import com.github.jelmerk.spark.util.PipelineModels
import org.apache.spark.SparkConf
import org.apache.spark.ml.{Pipeline, PipelineModel}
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
    spark.sparkContext
      .parallelize(vectors.zipWithIndex.map { case (v, id) => (id, Vectors.dense(v)) })
      .toDF("id", "features")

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
        val counts = partitionCounts(fitted.fit(items).transform(items))

        counts.keySet should be((0 until numPartitions).toSet)
        counts.values.max.toDouble should be <= capacity
        counts.values.min.toDouble should be >= minLoad
      }
    }

    "report the number of items in each partition" in {
      Seq(model, indexedModel).foreach { fitted =>
        val counts = partitionCounts(fitted.transform(items))
        val sizes  = fitted.partitionSizes().select("partition", "numItems").as[(Int, Long)].collect().toMap

        sizes should be(counts)
      }
    }

    "route queries to the partitions that hold their nearest neighbours" in {
      routingRecall(model) should be >= 0.95
    }

    "compute fine clusters in two levels and find nearest clusters with an index" in {
      indexedModel.centroidIndex shouldBe a[HnswIndex[_, _, _, _]]
      indexedModel.centroidIndex.size should be(64 +- 16)
      partitionCounts(indexedModel.transform(items)).values.max.toDouble should be <= capacity
      routingRecall(indexedModel) should be >= 0.95
    }

    "accept float arrays, double arrays and vectors" in {
      val doubles = items.select(col("id"), udf((v: Vector) => v.toArray).apply(col("features")).as("features"))
      val floats  = doubles.select(col("id"), col("features").cast("array<float>").as("features"))

      Seq(items, doubles, floats).foreach { frame =>
        val fitted = partitioner.fit(frame)
        fitted.transform(frame).schema("partition").dataType should be(IntegerType)
        fitted.transform(frame).schema("partitions").dataType should be(ArrayType(IntegerType, containsNull = false))
        fitted.transform(frame).where(functions.size(col("partitions")) === 0).count() should be(0L)
      }
    }

    "partition by cosine distance" in {
      val fitted = partitioner.copy(ParamMap.empty).setDistanceFunction("cosine").fit(items)

      partitionCounts(fitted.transform(items)).values.max.toDouble should be <= capacity
    }

    "save and load a model" in {
      saveAndLoad(model).centroidIndex.isInstanceOf[HnswIndex[_, _, _, _]] should be(false)
    }

    "save and load a model with a centroid index" in {
      saveAndLoad(indexedModel).centroidIndex shouldBe a[HnswIndex[_, _, _, _]]
    }

    "produce partitions an hnsw index can be built and queried with" in {
      val twoPartitions = partitioner.copy(ParamMap.empty).setNumPartitions(2).fit(items)
      val hnsw          = new HnswSimilarity()
        .setIdentifierCol("id")
        .setFeaturesCol("features")
        .setDistanceFunction("euclidean")
        .setNumPartitions(2)
        .setNumThreads(1)
        .setK(5)
        .setPartitionCol("partition")
        .setQueryPartitionsCol("partitions")

      withResource(hnsw.fit(twoPartitions.transform(items))) { index =>
        val results = index.transform(twoPartitions.transform(items.where(col("id") < 10)))

        results.where(functions.size(col("prediction")) =!= 5).count() should be(0L)
      }
    }

    "be a stage of a pipeline with a quantizer and an index" in {
      val pipeline = new Pipeline().setStages(
        Array(
          partitioner.copy(ParamMap.empty).setNumPartitions(2),
          new ScalarQuantizer().setInputCol("features").setOutputCol("quantized"),
          new HnswSimilarity()
            .setIdentifierCol("id")
            .setFeaturesCol("quantized")
            .setDistanceFunction("euclidean")
            .setNumPartitions(2)
            .setNumThreads(1)
            .setK(5)
            .setPartitionCol("partition")
            .setQueryPartitionsCol("partitions")
        )
      )

      def nearest(model: PipelineModel): Map[Int, Seq[Int]] =
        model
          .transform(items.where(col("id") < 10))
          .select(col("id"), col("prediction.neighbor"))
          .as[(Int, Seq[Int])]
          .collect()
          .toMap

      withTempFolder { dir =>
        val path   = new File(dir, "pipeline").toString
        val fitted = pipeline.fit(items)

        val expected = withResource(PipelineModels.closeable(fitted)) { _ =>
          fitted.write.overwrite().save(path)
          nearest(fitted)
        }

        expected.keySet should be((0 until 10).toSet)
        expected.foreach { case (id, neighbors) => neighbors.head should be(id) }
        fitted.stages.collect { case index: HnswSimilarityModel => index.isClosed } should be(Array(true))

        val loaded = PipelineModel.load(path)
        withResource(PipelineModels.closeable(loaded)) { _ =>
          nearest(loaded) should be(expected)
        }
      }
    }

    "fail on a null element in the features when fitting and when routing" in {
      val floats = items.select(udf((v: Vector) => v.toArray.map(_.toFloat)).apply(col("features")).as("features"))
      val broken = floats.union(spark.sparkContext.parallelize(Seq(Seq[java.lang.Float](1.0f, null))).toDF("features"))

      val fitted = partitioner.fit(floats)
      Seq[() => Any](() => partitioner.fit(broken), () => fitted.transform(broken).collect()).foreach { run =>
        rootCause(intercept[Exception](run())).getMessage should be("Features column features contains a null element.")
      }
    }

    "fail when numFineClusters is below numPartitions" in {
      val exception =
        intercept[IllegalArgumentException](partitioner.copy(ParamMap.empty).setNumFineClusters(2).fit(items))
      exception.getMessage should be("numFineClusters (2) must be at least numPartitions (4).")
    }

    "fail when the items form fewer distinct clusters than partitions" in {
      val duplicates = spark.sparkContext.parallelize(Seq.fill(100)(Tuple1(Vectors.dense(1.0, 2.0)))).toDF("features")
      val exception  = intercept[IllegalArgumentException](partitioner.fit(duplicates))
      exception.getMessage should startWith("Found only 1 fine clusters")
    }

    "report the number of items in each partition after dropping fine clusters without items" in {
      val random     = new Random(7L)
      val points     = Seq.fill(40)(Vectors.dense(Array.fill(4)(random.nextGaussian() * 10.0)))
      val duplicates = spark.sparkContext.parallelize(points.flatMap(Seq.fill(25)(_)).map(Tuple1(_))).toDF("features")
      val fitted     = partitioner
        .copy(ParamMap.empty)
        .setNumFineClusters(64)
        .setTwoLevelThreshold(16)
        .setCentroidIndexThreshold(16)
        .fit(duplicates)

      fitted.centroidIndex.size should be < 64
      val counts = partitionCounts(fitted.transform(duplicates))
      val sizes  = fitted.partitionSizes().select("partition", "numItems").as[(Int, Long)].collect().toMap
      sizes.filter { case (_, size) => size > 0 } should be(counts)
    }

    "fail when every vector is zero with cosine distance" in {
      val zeros     = spark.sparkContext.parallelize(Seq.fill(100)(Tuple1(Vectors.dense(0.0, 0.0)))).toDF("features")
      val exception = intercept[IllegalArgumentException](
        partitioner.copy(ParamMap.empty).setDistanceFunction("cosine").fit(zeros)
      )
      exception.getMessage should be("Every sampled vector is zero, which has no direction to cluster on.")
    }

    "accept minProbe above maxProbe with the fixed strategy" in {
      model
        .copy(ParamMap.empty)
        .setProbeStrategy("fixed")
        .setMinProbe(3)
        .setMaxProbe(2)
        .transform(items)
        .count() should be(
        numItems.toLong
      )
    }

    "add the query partitions column to the schema before fitting" in {
      partitioner.transformSchema(items.schema).fieldNames should contain("partitions")
    }

    "share one broadcast of the centroid index between copies of a model" in {
      model.copy(ParamMap.empty).sharedIndex should be theSameInstanceAs model.sharedIndex
    }

    "restore the defaults a model was saved with" in {
      val loaded = saveAndLoad(model)
      loaded.params.foreach(param => loaded.getDefault(param) should be(model.getDefault(param)))
    }

    "fit on items that already have a column named like the query partitions column" in {
      partitioner.fit(items.withColumn("partitions", lit(1))).numPartitions should be(numPartitions)
    }

    "fit the same clusters in two levels for the same seed" in {
      val twoLevel = partitioner.copy(ParamMap.empty).setTwoLevelThreshold(16)
      val first    = twoLevel.fit(items)
      val second   = twoLevel.fit(items)
      second.clusterPartitions.toSeq should be(first.clusterPartitions.toSeq)
      (0 until first.centroidIndex.size).foreach { c =>
        second.centroidIndex(c).vector.toSeq should be(first.centroidIndex(c).vector.toSeq)
      }
    }

    "reuse the broadcast of the centroid index" in {
      model.sharedIndex.broadcast should be theSameInstanceAs model.sharedIndex.broadcast
    }

    "fail on vectors with a different number of dimensions" in {
      val short = spark.sparkContext.parallelize(Seq(Tuple1(Vectors.dense(1.0, 2.0)))).toDF("features")
      rootCause(intercept[Exception](model.transform(short).collect())).getMessage should be(
        "Features column features has a vector of 2 dimensions, expected 16."
      )
    }

    "keep only fine clusters that items were assigned to" in {
      Seq(model, indexedModel).foreach(_.clusterSizes.forall(_ > 0) should be(true))
    }

    "fail on vectors with a different number of dimensions when fitting" in {
      val mixed = items
        .select("features")
        .union(spark.sparkContext.parallelize(Seq(Tuple1(Vectors.dense(1.0, 2.0)))).toDF("features"))
      rootCause(intercept[Exception](partitioner.fit(mixed))).getMessage should be(
        "Features column features has a vector of 2 dimensions, expected 16."
      )
    }

    "produce the schema it declares" in {
      val fitted = partitioner.fit(items)
      fitted.transform(items).schema should be(fitted.transformSchema(items.schema))
      fitted.transform(items).schema("partition").nullable should be(false)
    }

    "broadcast the centroid index again after it is closed" in {
      val fitted = partitioner.fit(items)
      fitted.transform(items).count() should be(numItems.toLong)
      fitted.close()
      fitted.transform(items).count() should be(numItems.toLong)
    }

    "fail when minProbe exceeds maxProbe" in {
      val exception =
        intercept[IllegalArgumentException](model.copy(ParamMap.empty).setMinProbe(3).setMaxProbe(2).transform(items))
      exception.getMessage should be("minProbe (3) must not exceed maxProbe (2).")
    }

    "route to every partition when more partitions are probed than exist" in {
      val routed = model.copy(ParamMap.empty).setProbeStrategy("fixed").setNumProbe(10).transform(items.limit(5))
      routed.select("partitions").as[Seq[Int]].collect().foreach(_.sorted should be(0 until numPartitions))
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

  private def rootCause(throwable: Throwable): Throwable =
    Option(throwable.getCause).map(rootCause).getOrElse(throwable)

  private def routingRecall(fitted: BalancedPartitionerModel): Double = {
    val partitionOf = fitted.transform(items).select("id", "partition").as[(Int, Int)].collect().toMap

    val routed = fitted
      .copy(ParamMap.empty)
      .setProbeStrategy("fixed")
      .setNumProbe(1)
      .transform(items.where(col("id") < 200))
      .select("id", "partitions")
      .as[(Int, Seq[Int])]
      .collect()

    val recalls = routed.map { case (id, partitions) =>
      val query      = vectors(id)
      val neighbours = vectors.indices.sortBy(i => doubleEuclideanDistance(vectors(i), query)).take(10)
      neighbours.count(n => partitions.contains(partitionOf(n))).toDouble / neighbours.size
    }
    recalls.sum / recalls.length
  }

  private def saveAndLoad(fitted: BalancedPartitionerModel): BalancedPartitionerModel =
    withTempFolder { folder =>
      val path  = new File(folder, "model").getCanonicalPath
      val saved = fitted.copy(ParamMap.empty).setNumProbe(2).setProbeStrategy("fixed")
      saved.write.overwrite().save(path)

      val loaded = BalancedPartitionerModel.load(path)

      loaded.uid should be(saved.uid)
      loaded.numPartitions should be(numPartitions)
      loaded.getNumProbe should be(2)
      loaded.getProbeStrategy should be("fixed")
      loaded.transform(items).select("partitions").as[Seq[Int]].collect() should be(
        saved.transform(items).select("partitions").as[Seq[Int]].collect()
      )
      loaded.transform(items).select("partition").as[Int].collect() should be(
        saved.transform(items).select("partition").as[Int].collect()
      )
      loaded
    }
}
