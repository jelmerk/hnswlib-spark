package com.github.jelmerk.examples.emr

import scala.util.Using

import com.github.jelmerk.spark.knn.bruteforce.BruteForceSimilarityModel
import com.github.jelmerk.spark.knn.evaluation.KnnSimilarityEvaluator
import com.github.jelmerk.spark.knn.hnsw.HnswSimilarityModel
import org.apache.spark.sql.SparkSession

/** Evaluates the accuracy of the hnsw index against the brute force index. */
object Evaluate {

  def main(args: Array[String]): Unit = {
    val arguments = Args(args)
    val spark     = SparkSession.builder().getOrCreate()

    import spark.implicits._

    val k      = arguments.int("k")
    val sample = spark
      .table(arguments("input"))
      .sample(withReplacement = false, arguments.double("fraction"), arguments.int("seed"))

    Using.resources(
      HnswSimilarityModel.read.load(arguments("hnsw_model")),
      BruteForceSimilarityModel.read.load(arguments("bruteforce_model"))
    ) { (hnswModel, bruteForceModel) =>
      hnswModel.setK(k).setPredictionCol("approximate")
      bruteForceModel.setK(k).setPredictionCol("exact")

      val results = bruteForceModel.transform(hnswModel.transform(sample))

      val accuracy = new KnnSimilarityEvaluator()
        .setApproximateNeighborsCol("approximate")
        .setExactNeighborsCol("exact")
        .evaluate(results)

      Seq((k, accuracy)).toDF("k", "accuracy").writeTo(arguments("output")).createOrReplace()
    }

    spark.stop()
  }
}
