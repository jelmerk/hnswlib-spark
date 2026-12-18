package com.github.jelmerk.examples.emr

import com.github.jelmerk.spark.conversion.VectorConverter
import com.github.jelmerk.spark.linalg.Normalizer
import org.apache.spark.ml.feature.VectorAssembler
import org.apache.spark.sql.SparkSession

/** Converts and normalizes the input data and saves it as a table. */
object Convert {

  def main(args: Array[String]): Unit = {
    val arguments = Args(args)
    val spark     = SparkSession.builder().getOrCreate()

    val words = spark.read
      .option("inferSchema", "true")
      .option("quote", "\u0000")
      .option("delimiter", " ")
      .csv(arguments("input"))
      .withColumnRenamed("_c0", "id")

    val assembler = new VectorAssembler().setInputCols(words.columns.tail).setOutputCol("features_as_vector")
    val converter =
      new VectorConverter().setInputCol("features_as_vector").setOutputCol("features").setOutputType("array<float>")
    val normalizer = new Normalizer().setInputCol("features").setOutputCol("normalized_features")

    normalizer
      .transform(converter.transform(assembler.transform(words)))
      .select("id", "normalized_features")
      .writeTo(arguments("output"))
      .createOrReplace()

    spark.stop()
  }
}
