package com.github.jelmerk.spark.knn

import java.io.File

import scala.util.Random

import com.github.jelmerk.TestHelpers._
import com.github.jelmerk.spark.SharedSparkContext
import com.github.jelmerk.spark.knn.bruteforce.BruteForceSimilarity
import com.github.jelmerk.spark.knn.hnsw.{HnswSimilarity, HnswSimilarityModel}
import com.github.jelmerk.spark.quantization.ScalarQuantizer
import com.github.jelmerk.spark.util.PipelineModels
import org.apache.spark.SparkConf
import org.apache.spark.ml.{Pipeline, PipelineModel}
import org.apache.spark.ml.param.ParamMap
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.types.Metadata
import org.scalatest.matchers.should.Matchers._
import org.scalatest.wordspec.AnyWordSpec

class QuantizedSimilaritySpec extends AnyWordSpec with SharedSparkContext {

  import spark.implicits._

  override def conf: SparkConf = super.conf
    .set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
    .set("spark.kryo.registrator", "com.github.jelmerk.spark.HnswLibKryoRegistrator")
    .set("spark.speculation", "false")

  private val vectors: Seq[Array[Float]] = {
    val random = new Random(42)
    Seq.fill(200)(Array.fill(16)(random.nextGaussian().toFloat))
  }

  private def items: DataFrame = vectors.zipWithIndex.map { case (v, id) => (id, v) }.toDF("id", "features")

  private val quantizer = new ScalarQuantizer()
    .setInputCol("features")
    .setOutputCol("quantized")

  private val hnsw = new HnswSimilarity()
    .setIdentifierCol("id")
    .setFeaturesCol("quantized")
    .setDistanceFunction("euclidean")
    .setNumPartitions(2)
    .setNumThreads(1)
    .setK(5)

  private val bruteForce = new BruteForceSimilarity()
    .setIdentifierCol("id")
    .setFeaturesCol("quantized")
    .setDistanceFunction("euclidean")
    .setNumPartitions(2)
    .setNumThreads(1)
    .setK(5)

  private def nearest(model: PipelineModel, queries: DataFrame): Map[Int, Seq[Int]] =
    model
      .transform(queries)
      .select($"id", $"prediction.neighbor")
      .as[(Int, Seq[Int])]
      .collect()
      .toMap

  "A quantized index" should {

    "find each item as its own nearest neighbor with hnsw" in {
      val model = new Pipeline().setStages(Array(quantizer, hnsw)).fit(items)

      withResource(PipelineModels.closeable(model)) { _ =>
        nearest(model, items).foreach { case (id, neighbors) => neighbors.head should be(id) }
      }
    }

    "find each item as its own nearest neighbor with brute force" in {
      val model = new Pipeline().setStages(Array(quantizer, bruteForce)).fit(items)

      withResource(PipelineModels.closeable(model)) { _ =>
        nearest(model, items).foreach { case (id, neighbors) => neighbors.head should be(id) }
      }
    }

    "search with the inner product" in {
      val model = new Pipeline()
        .setStages(Array(quantizer, hnsw.copy(ParamMap.empty).setDistanceFunction("inner-product")))
        .fit(items)

      withResource(PipelineModels.closeable(model)) { _ =>
        val result = model.transform(items)
        result.schema("prediction").dataType.simpleString should include("distance:float")
        result.count() should be(vectors.size)
      }
    }

    "reject cosine distance and point to normalizing the vectors" in {
      val quantized = quantizer.fit(items).transform(items)

      the[IllegalArgumentException] thrownBy hnsw
        .copy(ParamMap.empty)
        .setDistanceFunction("cosine")
        .fit(quantized) should have message
      "Distance function cosine cannot be used with quantized vectors. " +
      "Normalize the vectors with Normalizer before quantizing them and use inner-product."
    }

    "reject other distance functions" in {
      val quantized = quantizer.fit(items).transform(items)

      the[IllegalArgumentException] thrownBy hnsw
        .copy(ParamMap.empty)
        .setDistanceFunction("manhattan")
        .fit(quantized) should have message
      "Distance function manhattan cannot be used with quantized vectors, use euclidean or inner-product."
    }

    "reject queries quantized by a different quantizer model" in {
      val quantizerModel = quantizer.fit(items)
      val otherModel     = quantizer.copy(ParamMap.empty).setConfidenceInterval(0.9).fit(items)

      withResource(hnsw.fit(quantizerModel.transform(items))) { model =>
        the[IllegalArgumentException] thrownBy model.transform(otherModel.transform(items)) should have message
        "Column quantized was produced by a different quantizer model than the codes in the index."
      }
    }

    "accept queries without quantizer metadata" in {
      val quantizerModel = quantizer.fit(items)

      withResource(hnsw.fit(quantizerModel.transform(items))) { model =>
        val queries = quantizerModel
          .transform(items)
          .withColumn("quantized", col("quantized").as("quantized", Metadata.empty))

        model.transform(queries).count() should be(vectors.size)
      }
    }

    "save and load a pipeline with a quantizer and an index" in {
      withTempFolder { dir =>
        val path  = new File(dir, "model").toString
        val model = new Pipeline().setStages(Array(quantizer, hnsw)).fit(items)

        val expected = withResource(PipelineModels.closeable(model)) { _ =>
          model.write.overwrite().save(path)
          nearest(model, items)
        }

        val loaded = PipelineModel.load(path)

        withResource(PipelineModels.closeable(loaded)) { _ =>
          loaded.stages.last shouldBe a[HnswSimilarityModel]
          nearest(loaded, items) should be(expected)
        }
      }
    }
  }
}
