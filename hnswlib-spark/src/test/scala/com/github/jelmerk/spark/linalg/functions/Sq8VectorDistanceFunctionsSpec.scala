package com.github.jelmerk.spark.linalg.functions

import scala.util.Random

import com.github.jelmerk.spark.quantization.Sq8Vector
import org.scalatest.matchers.should.Matchers._
import org.scalatest.wordspec.AnyWordSpec

class Sq8VectorDistanceFunctionsSpec extends AnyWordSpec {

  private val random = new Random(11)

  private def code(length: Int): Sq8Vector =
    Sq8Vector(Array.fill(length)(random.nextInt(256).toByte), random.nextFloat(), random.nextFloat())

  private val pairs = (0 to 100).map(length => (code(length), code(length)))

  "Sq8VectorDistanceFunctions" should {

    "compute the euclidean distance of unsigned bytes" in {
      val u = Sq8Vector(Array(0.toByte, 255.toByte, 10.toByte), 0.5f, 0f)
      val v = Sq8Vector(Array(255.toByte, 0.toByte, 13.toByte), 0.5f, 0f)

      Sq8VectorDistanceFunctions.euclideanDistance(u, v) should be(0.5f * math.sqrt(255 * 255 * 2 + 9).toFloat)
    }

    "compute the inner product of unsigned bytes" in {
      val u = Sq8Vector(Array(255.toByte, 2.toByte), 0.5f, 0.25f)
      val v = Sq8Vector(Array(255.toByte, 3.toByte), 0.5f, 0.5f)

      Sq8VectorDistanceFunctions.innerProduct(u, v) should be(1 - (0.25f * (255 * 255 + 6) + 0.75f))
    }

    "compute the same euclidean distance with the vector api" in {
      pairs.foreach { case (u, v) =>
        Sq8VectorDistanceFunctions.vectorApiEuclideanDistance(u, v) should be(
          Sq8VectorDistanceFunctions.euclideanDistance(u, v)
        )
      }
    }

    "compute the same inner product with the vector api" in {
      pairs.foreach { case (u, v) =>
        Sq8VectorDistanceFunctions.vectorApiInnerProduct(u, v) should be(Sq8VectorDistanceFunctions.innerProduct(u, v))
      }
    }
  }
}
