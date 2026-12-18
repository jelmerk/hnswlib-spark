package com.github.jelmerk.examples.emr

import com.github.jelmerk.spark.knn.bruteforce.BruteForceSimilarity
import org.apache.spark.sql.SparkSession

/** Constructs the brute force index and saves it. */
object BruteForceIndex {

  def main(args: Array[String]): Unit = {
    val arguments = Args(args)
    val spark     = SparkSession.builder().getOrCreate()

    val bruteForce = new BruteForceSimilarity()
      .setIdentifierCol("id")
      .setFeaturesCol("normalized_features")
      .setDistanceFunction("inner-product")
      .setNumPartitions(arguments.int("num_partitions"))
      .setNumThreads(arguments.int("num_threads"))

    val model = bruteForce.fit(spark.table(arguments("input")))
    try {
      model.write.overwrite().save(arguments("output"))
    } finally {
      model.dispose()
    }

    spark.stop()
  }
}
