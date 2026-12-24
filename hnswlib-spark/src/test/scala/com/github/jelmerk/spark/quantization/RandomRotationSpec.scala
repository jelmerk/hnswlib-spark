package com.github.jelmerk.spark.quantization

import org.scalatest.matchers.should.Matchers._
import org.scalatest.wordspec.AnyWordSpec

class RandomRotationSpec extends AnyWordSpec {

  private def norm(v: Array[Float]): Double = math.sqrt(v.map(x => x.toDouble * x).sum)

  "RandomRotation" should {

    "preserve the length of vectors" in {
      val rotation = RandomRotation(16, 7L)
      val vector   = Array.tabulate(16)(i => i.toFloat - 8)

      norm(rotation.rotate(vector)) should be(norm(vector) +- 1e-4)
    }

    "preserve the inner product of vectors" in {
      val rotation = RandomRotation(16, 7L)
      val u        = Array.tabulate(16)(i => i.toFloat)
      val v        = Array.tabulate(16)(i => 16 - i.toFloat)

      val before = u.zip(v).map { case (a, b) => a * b }.sum
      val after  = rotation.rotate(u).zip(rotation.rotate(v)).map { case (a, b) => a * b }.sum

      after should be(before +- 1e-2f)
    }

    "be the same for the same seed" in {
      val vector = Array.tabulate(8)(_.toFloat)

      RandomRotation(8, 3L).rotate(vector) should be(RandomRotation(8, 3L).rotate(vector))
    }
  }
}
