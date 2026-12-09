package com.github.jelmerk.spark.knn

import com.github.jelmerk.hnswlib.scala.floatCanberraDistance
import com.github.jelmerk.spark.linalg.functions.FloatArrayDistanceFunctions
import org.apache.spark.ml.linalg.Vectors
import org.scalatest.matchers.should.Matchers._
import org.scalatest.wordspec.AnyWordSpec

class DistanceFunctionsSpec extends AnyWordSpec {

  private val names = Seq("bray-curtis", "canberra", "correlation", "cosine", "euclidean", "inner-product", "manhattan")

  private val zero     = Array(0d, 0d, 0d, 0d, 0d)
  private val constant = Array(2d, 2d, 2d, 2d, 2d)
  private val other    = Array(1d, 0d, 0d, 0d, 3d)

  private val pairs = Seq(zero -> other, other -> zero, zero -> zero, constant -> other, other -> constant)

  "distance functions" should {

    names.foreach { name =>
      s"return finite $name distances for zero and constant float arrays" in {
        pairs.foreach { case (u, v) =>
          floatArrayDistanceFunction(name)(u.map(_.toFloat), v.map(_.toFloat)).isNaN should be(false)
        }
      }

      s"return finite $name distances for zero and constant double arrays" in {
        pairs.foreach { case (u, v) => doubleArrayDistanceFunction(name)(u, v).isNaN should be(false) }
      }

      s"return finite $name distances for zero and constant vectors" in {
        pairs.foreach { case (u, v) =>
          vectorDistanceFunction(name)(Vectors.dense(u), Vectors.dense(v)).isNaN should be(false)
          vectorDistanceFunction(name)(Vectors.dense(u).toSparse, Vectors.dense(v).toSparse).isNaN should be(false)
        }
      }
    }

    "return finite distances for zero and constant float arrays without the vector API" in {
      val functions = Seq[(Array[Float], Array[Float]) => Float](
        FloatArrayDistanceFunctions.brayCurtisDistance,
        floatCanberraDistance,
        FloatArrayDistanceFunctions.correlationDistance,
        FloatArrayDistanceFunctions.cosineDistance
      )

      for {
        function <- functions
        (u, v)   <- pairs
      } function(u.map(_.toFloat), v.map(_.toFloat)).isNaN should be(false)
    }

    "treat a zero vector as having cosine distance 1" in {
      floatArrayDistanceFunction("cosine")(zero.map(_.toFloat), other.map(_.toFloat)) should be(1f)
      doubleArrayDistanceFunction("cosine")(zero, other) should be(1d)
      vectorDistanceFunction("cosine")(Vectors.dense(zero), Vectors.dense(other)) should be(1d)
      vectorDistanceFunction("cosine")(Vectors.dense(zero).toSparse, Vectors.dense(other).toSparse) should be(1d)
    }

    "give identical tiny vectors cosine distance 0" in {
      val tiny = Array(1e-6, 0d)
      vectorDistanceFunction("cosine")(Vectors.dense(tiny), Vectors.dense(tiny)) should be(0d +- 1e-9)
      vectorDistanceFunction("cosine")(Vectors.dense(tiny).toSparse, Vectors.dense(tiny).toSparse) should be(0d +- 1e-9)
    }

    "treat two zero vectors as having bray-curtis distance 0" in {
      floatArrayDistanceFunction("bray-curtis")(zero.map(_.toFloat), zero.map(_.toFloat)) should be(0f)
      doubleArrayDistanceFunction("bray-curtis")(zero, zero) should be(0d)
    }

    "treat a constant vector as having correlation distance 1" in {
      floatArrayDistanceFunction("correlation")(constant.map(_.toFloat), other.map(_.toFloat)) should be(1f)
      doubleArrayDistanceFunction("correlation")(constant, other) should be(1d)
      vectorDistanceFunction("correlation")(Vectors.dense(constant), Vectors.dense(other)) should be(1d)
      vectorDistanceFunction("correlation")(Vectors.dense(constant).toSparse, Vectors.dense(other).toSparse) should be(
        1d
      )
    }

    "ignore positions that are zero in both vectors for canberra" in {
      val u = Array(0f, 0f, 0f, 0f, 1f)
      val v = Array(0f, 0f, 0f, 0f, 3f)
      floatArrayDistanceFunction("canberra")(u, v) should be(0.5f)
    }
  }
}
