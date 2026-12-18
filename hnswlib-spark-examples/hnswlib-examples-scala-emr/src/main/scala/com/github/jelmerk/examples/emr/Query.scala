package com.github.jelmerk.examples.emr

import com.github.jelmerk.spark.knn.hnsw.HnswSimilarityModel
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions.{col, posexplode}

/** Queries the hnsw index and saves one row per neighbor. */
object Query {

  def main(args: Array[String]): Unit = {
    val arguments = Args(args)
    val spark     = SparkSession.builder().getOrCreate()

    val model = HnswSimilarityModel.read.load(arguments("model"))
    try {
      model
        .setK(arguments.int("k"))
        .transform(spark.table(arguments("input")))
        .select(col("id"), posexplode(col("prediction")).as(Seq("position", "result")))
        .select(
          col("id"),
          (col("position") + 1).as("rank"),
          col("result.neighbor").as("neighbor"),
          col("result.distance").as("distance")
        )
        .writeTo(arguments("output"))
        .createOrReplace()
    } finally {
      model.dispose()
    }

    spark.stop()
  }
}
