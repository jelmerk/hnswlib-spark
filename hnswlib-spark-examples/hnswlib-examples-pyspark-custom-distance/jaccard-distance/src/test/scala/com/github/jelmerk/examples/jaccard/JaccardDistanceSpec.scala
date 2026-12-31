package com.github.jelmerk.examples.jaccard

import org.apache.spark.ml.linalg.Vectors
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers._

class JaccardDistanceSpec extends AnyFunSuite {

  private val distance = new JaccardDistance

  test("binary sparse vectors") {
    val u = Vectors.sparse(10, Array(1, 3, 5, 7), Array(1.0, 1.0, 1.0, 1.0))
    val v = Vectors.sparse(10, Array(3, 5, 8), Array(1.0, 1.0, 1.0))

    distance(u, v) shouldBe (1.0 - 2.0 / 5.0) +- 1e-12
  }

  test("weighted sparse vectors") {
    val u = Vectors.sparse(4, Array(0, 1), Array(2.0, 1.0))
    val v = Vectors.sparse(4, Array(1, 2), Array(3.0, 1.0))

    distance(u, v) shouldBe (1.0 - 1.0 / 6.0) +- 1e-12
  }

  test("dense vectors give the same distance as sparse vectors") {
    val u = Vectors.sparse(4, Array(0, 1), Array(2.0, 1.0))
    val v = Vectors.sparse(4, Array(1, 2), Array(3.0, 1.0))

    distance(u.toDense, v.toDense) shouldBe distance(u, v) +- 1e-12
    distance(u.toDense, v) shouldBe distance(u, v) +- 1e-12
  }

  test("identical vectors") {
    val u = Vectors.sparse(4, Array(0, 3), Array(1.0, 1.0))

    distance(u, u) shouldBe 0.0
  }

  test("disjoint vectors") {
    val u = Vectors.sparse(4, Array(0), Array(1.0))
    val v = Vectors.sparse(4, Array(1), Array(1.0))

    distance(u, v) shouldBe 1.0
  }

  test("empty vectors") {
    distance(Vectors.sparse(4, Array.empty, Array.empty), Vectors.sparse(4, Array.empty, Array.empty)) shouldBe 0.0
  }
}
