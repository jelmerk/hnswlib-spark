package com.github.jelmerk.spark.conversion

import java.io.File

import com.github.jelmerk.TestHelpers._
import com.github.jelmerk.spark.SharedSparkContext
import org.apache.spark.ml.Pipeline
import org.apache.spark.ml.linalg._
import org.apache.spark.sql.Encoder
import org.apache.spark.sql.catalyst.encoders.ExpressionEncoder
import org.scalatest.matchers.should.Matchers._
import org.scalatest.wordspec.AnyWordSpec

class VectorConverterSpec extends AnyWordSpec with SharedSparkContext {

  import spark.implicits._

  private implicit val denseVectorEncoder: Encoder[DenseVector] = ExpressionEncoder()

  "VectorConverter" should {

    "convert dense vector to float array" in {
      val input     = Seq(Tuple1(Vectors.dense(Array(1d, 2d, 3d)))) toDF "in"
      val converter = new VectorConverter().setInputCol("in").setOutputCol("out").setOutputType("array<float>")
      val result    = converter.transform(input).select("out").as[Array[Float]].head()

      result should be(Array(1f, 2f, 3f))
    }

    "convert double array to float array" in {
      val input     = Seq(Tuple1(Array(1d, 2d, 3d))) toDF "in"
      val converter = new VectorConverter().setInputCol("in").setOutputCol("out").setOutputType("array<float>")
      val result    = converter.transform(input).select("out").as[Array[Float]].head()

      result should be(Array(1f, 2f, 3f))
    }

    "convert dense vector to double array" in {
      val input     = Seq(Tuple1(Vectors.dense(Array(1d, 2d, 3d)))) toDF "in"
      val converter = new VectorConverter().setInputCol("in").setOutputCol("out").setOutputType("array<double>")
      val result    = converter.transform(input).select("out").as[Array[Double]].head()

      result should be(Array(1d, 2d, 3d))
    }

    "convert float array to double array" in {
      val input     = Seq(Tuple1(Array(1f, 2f, 3f))) toDF "in"
      val converter = new VectorConverter().setInputCol("in").setOutputCol("out").setOutputType("array<double>")
      val result    = converter.transform(input).select("out").as[Array[Double]].head()

      result should be(Array(1d, 2d, 3d))
    }

    "pass through a float array when converting to float array" in {
      val input     = Seq(Tuple1(Array(1f, 2f, 3f))) toDF "in"
      val converter = new VectorConverter().setInputCol("in").setOutputCol("out")
      val result    = converter.transform(input).select("out").as[Array[Float]].head()

      result should be(Array(1f, 2f, 3f))
    }

    "pass through a double array when converting to double array" in {
      val input     = Seq(Tuple1(Array(1d, 2d, 3d))) toDF "in"
      val converter = new VectorConverter().setInputCol("in").setOutputCol("out").setOutputType("array<double>")
      val result    = converter.transform(input).select("out").as[Array[Double]].head()

      result should be(Array(1d, 2d, 3d))
    }

    "pass through a vector when converting to vector" in {
      val input     = Seq(Tuple1(Vectors.dense(Array(1d, 2d, 3d)))) toDF "in"
      val converter = new VectorConverter().setInputCol("in").setOutputCol("out").setOutputType("vector")
      val result    = converter.transform(input).select("out").as[DenseVector].head()

      result should be(Vectors.dense(Array(1d, 2d, 3d)))
    }

    "reject an unknown output type" in {
      an[IllegalArgumentException] should be thrownBy new VectorConverter().setOutputType("array<int>")
    }

    "convert float array to dense vector" in {
      val input     = Seq(Tuple1(Array(1f, 2f, 3f))) toDF "in"
      val converter = new VectorConverter().setInputCol("in").setOutputCol("out").setOutputType("vector")
      val result    = converter.transform(input).select("out").as[DenseVector].head()

      result should be(Vectors.dense(Array(1d, 2d, 3d)))
    }

    "convert double array to dense vector" in {
      val input     = Seq(Tuple1(Array(1d, 2d, 3d))) toDF "in"
      val converter = new VectorConverter().setInputCol("in").setOutputCol("out").setOutputType("vector")
      val result    = converter.transform(input).select("out").as[DenseVector].head()

      result should be(Vectors.dense(Array(1d, 2d, 3d)))
    }

    "convert float array to double array in a pipeline" in {
      val input     = Seq(Tuple1(Array(1f, 2f, 3f))) toDF "in"
      val converter = new VectorConverter().setInputCol("in").setOutputCol("out").setOutputType("array<double>")
      val model     = new Pipeline().setStages(Array(converter)).fit(input)
      val result    = model.transform(input).select("out").as[Array[Double]].head()

      result should be(Array(1d, 2d, 3d))
    }

    "save and load converter" in {
      withTempFolder { dir =>
        val converter = new VectorConverter().setInputCol("in").setOutputCol("out").setOutputType("array<float>")

        val path = new File(dir, "converted").toString
        converter.write.overwrite().save(path)

        val loadedConverter = VectorConverter.read.load(path)

        loadedConverter.getInputCol should be(converter.getInputCol)
        loadedConverter.getOutputCol should be(converter.getOutputCol)
        loadedConverter.getOutputType should be(converter.getOutputType)
      }
    }
  }

}
