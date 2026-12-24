package com.github.jelmerk.spark.quantization

import java.io.File

import scala.util.Random

import com.github.jelmerk.TestHelpers._
import com.github.jelmerk.spark.SharedSparkContext
import com.github.jelmerk.spark.linalg.functions.Sq8VectorDistanceFunctions
import org.apache.spark.ml.linalg.Vectors
import org.apache.spark.ml.param.ParamMap
import org.apache.spark.sql.DataFrame
import org.scalatest.matchers.should.Matchers._
import org.scalatest.wordspec.AnyWordSpec

class ScalarQuantizerSpec extends AnyWordSpec with SharedSparkContext {

  import spark.implicits._

  private val dimensions = 32

  private val vectors: Seq[Array[Float]] = {
    val random = new Random(42)
    Seq.fill(500)(Array.fill(dimensions)(random.nextGaussian().toFloat))
  }

  private def items: DataFrame = vectors.zipWithIndex.map { case (v, id) => (id, v) }.toDF("id", "features")

  private val quantizer = new ScalarQuantizer()
    .setInputCol("features")
    .setOutputCol("quantized")
    .setSeed(1L)

  private def euclidean(u: Array[Float], v: Array[Float]): Float =
    math.sqrt(u.zip(v).map { case (a, b) => (a - b) * (a - b) }.sum.toDouble).toFloat

  private def innerProduct(u: Array[Float], v: Array[Float]): Float = 1 - u.zip(v).map { case (a, b) => a * b }.sum

  private def meanErrors(model: ScalarQuantizerModel): (Float, Float) = {
    val codes = vectors.map(model.encode)
    val pairs = vectors.zip(codes).sliding(2).map { case Seq(a, b) => (a, b) }.toSeq

    val euclideanError = pairs.map { case ((u, cu), (v, cv)) =>
      math.abs(euclidean(u, v) - Sq8VectorDistanceFunctions.euclideanDistance(cu, cv))
    }.sum / pairs.size

    val innerProductError = pairs.map { case ((u, cu), (v, cv)) =>
      math.abs(innerProduct(u, v) - Sq8VectorDistanceFunctions.innerProduct(cu, cv))
    }.sum / pairs.size

    (euclideanError, innerProductError)
  }

  "ScalarQuantizer" should {

    "approximate distances between rotated vectors" in {
      val model                               = quantizer.fit(items)
      val (euclideanError, innerProductError) = meanErrors(model)

      euclideanError should be < 0.3f
      innerProductError should be < 0.5f
    }

    "approximate distances between vectors that are not rotated" in {
      val model                               = quantizer.copy(ParamMap.empty).setRotate(false).fit(items)
      val (euclideanError, innerProductError) = meanErrors(model)

      euclideanError should be < 0.3f
      innerProductError should be < 0.5f
    }

    "approximate distances closely when the range covers all values" in {
      val model                               = quantizer.copy(ParamMap.empty).setConfidenceInterval(1).fit(items)
      val (euclideanError, innerProductError) = meanErrors(model)

      euclideanError should be < 0.02f
      innerProductError should be < 0.1f
    }

    "write one byte per dimension and the quantizer metadata to the output column" in {
      val model  = quantizer.fit(items)
      val result = model.transform(items)

      Sq8Vector.isDataType(result.schema("quantized").dataType) should be(true)
      QuantizerMetadata.fromMetadata(result.schema("quantized").metadata) should be(
        Some(QuantizerMetadata(QuantizerTypes.Sq8, model.fingerprint, dimensions))
      )
      result.select("quantized.*").as[Sq8Vector].head().code.length should be(dimensions)
    }

    "encode double arrays and dense vectors like float arrays" in {
      val model    = quantizer.fit(items)
      val expected = model.encode(vectors.head).code

      val doubles = Seq(Tuple1(vectors.head.map(_.toDouble))).toDF("features")
      val dense   = Seq(Tuple1(Vectors.dense(vectors.head.map(_.toDouble)))).toDF("features")

      model.transform(doubles).select("quantized.*").as[Sq8Vector].head().code should be(expected)
      model.transform(dense).select("quantized.*").as[Sq8Vector].head().code should be(expected)
    }

    "leave null vectors null" in {
      val model  = quantizer.fit(items)
      val input  = Seq(Tuple1(Option.empty[Array[Float]])).toDF("features")
      val result = model.transform(input).select("quantized").head()

      result.isNullAt(0) should be(true)
    }

    "reject a vector with a different number of dimensions" in {
      val model = quantizer.fit(items)

      the[IllegalArgumentException] thrownBy model.encode(Array(1f, 2f)) should have message
      s"Vector has 2 dimensions but the quantizer was fitted on vectors with $dimensions dimensions."
    }

    "reject an input column of an unsupported type" in {
      val input = Seq(Tuple1("text")).toDF("features")

      the[IllegalArgumentException] thrownBy quantizer.fit(input) should have message
      "Input column features must be a float array, double array or vector."
    }

    "save and load the model" in {
      withTempFolder { dir =>
        val path  = new File(dir, "model").toString
        val model = quantizer.fit(items)
        model.write.overwrite().save(path)

        val loaded = ScalarQuantizerModel.load(path)

        loaded.fingerprint should be(model.fingerprint)
        loaded.encode(vectors.head).code should be(model.encode(vectors.head).code)
      }
    }
  }
}
