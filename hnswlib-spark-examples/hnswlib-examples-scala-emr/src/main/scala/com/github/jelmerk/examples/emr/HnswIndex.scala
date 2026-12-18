package com.github.jelmerk.examples.emr

import scala.util.Using

import com.github.jelmerk.spark.knn.hnsw.HnswSimilarity
import org.apache.spark.sql.SparkSession

/** Constructs the hnsw index and saves it. */
object HnswIndex {

  def main(args: Array[String]): Unit = {
    val arguments = Args(args)
    val spark     = SparkSession.builder().getOrCreate()

    val hnsw = new HnswSimilarity()
      .setIdentifierCol("id")
      .setFeaturesCol("normalized_features")
      .setDistanceFunction("inner-product")
      .setM(arguments.int("m"))
      .setEf(arguments.int("ef"))
      .setEfConstruction(arguments.int("ef_construction"))
      .setNumPartitions(arguments.int("num_partitions"))
      .setNumThreads(arguments.int("num_threads"))

    Using.resource(hnsw.fit(spark.table(arguments("input")))) { model =>
      model.write.overwrite().save(arguments("output"))
    }

    spark.stop()
  }
}
