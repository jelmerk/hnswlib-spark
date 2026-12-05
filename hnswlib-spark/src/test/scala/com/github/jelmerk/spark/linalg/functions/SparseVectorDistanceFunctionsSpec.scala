package com.github.jelmerk.spark.linalg.functions

import scala.util.Random

import org.apache.spark.ml.linalg.Vector
import org.apache.spark.ml.linalg.Vectors
import org.scalactic.{Equality, TolerantNumerics}
import org.scalatest.funsuite.AnyFunSuite

class SparseVectorDistanceFunctionsSpec extends AnyFunSuite {

  private implicit val doubleEquality: Equality[Double] = TolerantNumerics.tolerantDoubleEquality(0.001)
  private val random                                    = new Random(1000L)

  test("produce the same result as dense vector functions") {

    // the dense functions should be well tested so lets just compare the results of the spare functions with the dense counterparts

    for (_ <- 1 to 100) {

      val a = createRandomVector()
      val b = createRandomVector()

      assert(
        DenseVectorDistanceFunctions.innerProduct(a.toDense, b.toDense) === SparseVectorDistanceFunctions
          .innerProductDistance(a.toSparse, b.toSparse)
      )
      assert(
        DenseVectorDistanceFunctions.cosineDistance(a.toDense, b.toDense) === SparseVectorDistanceFunctions
          .cosineDistance(a.toSparse, b.toSparse)
      )
      assert(
        DenseVectorDistanceFunctions.euclideanDistance(a.toDense, b.toDense) === SparseVectorDistanceFunctions
          .euclideanDistance(a.toSparse, b.toSparse)
      )
      assert(
        DenseVectorDistanceFunctions.brayCurtisDistance(a.toDense, b.toDense) === SparseVectorDistanceFunctions
          .brayCurtisDistance(a.toSparse, b.toSparse)
      )
      assert(
        DenseVectorDistanceFunctions.canberraDistance(a.toDense, b.toDense) === SparseVectorDistanceFunctions
          .canberraDistance(a.toSparse, b.toSparse)
      )
      assert(
        DenseVectorDistanceFunctions.manhattanDistance(a.toDense, b.toDense) === SparseVectorDistanceFunctions
          .manhattanDistance(a.toSparse, b.toSparse)
      )
      assert(
        DenseVectorDistanceFunctions.correlationDistance(a.toDense, b.toDense) === SparseVectorDistanceFunctions
          .correlationDistance(a.toSparse, b.toSparse)
      )

    }

  }

  test("correlation distance matches dense for vectors with different means") {
    val pairs = Seq(
      Vectors.dense(1, 0, 0, 2)     -> Vectors.dense(0, 5, 6, 0),
      Vectors.dense(1, 2, 0, 0)     -> Vectors.dense(0, 0, 3, 9),
      Vectors.dense(10, 0, 0, 0, 1) -> Vectors.dense(0, 1, 0, 0, 0)
    )

    pairs.foreach { case (a, b) =>
      assert(
        DenseVectorDistanceFunctions.correlationDistance(a.toDense, b.toDense) === SparseVectorDistanceFunctions
          .correlationDistance(a.toSparse, b.toSparse)
      )
    }
  }

  def createRandomVector(): Vector = Vectors.dense(
    Iterator
      .continually {
        val roll = random.nextInt(10)

        if (roll < 2) 0.0
        else if (roll > 6) random.nextDouble()
        else -random.nextDouble()
      }
      .take(1000)
      .toArray
  )

}
