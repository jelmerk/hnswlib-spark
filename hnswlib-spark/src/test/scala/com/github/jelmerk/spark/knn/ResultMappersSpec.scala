package com.github.jelmerk.spark.knn

import com.github.jelmerk.index.Neighbor
import org.apache.spark.ml.linalg.Vectors
import org.apache.spark.sql.Row
import org.scalatest.matchers.should.Matchers._
import org.scalatest.wordspec.AnyWordSpec

class ResultMappersSpec extends AnyWordSpec {

  private def neighbor(id: Int, distance: Float, label: Double, weight: Double = 1.0) =
    Neighbor(id, distance, label, weight)

  private val query = Row()

  "Votes" should {

    "give every neighbor its weight with uniform weighting" in {
      Votes(Seq(neighbor(1, 0.5f, 0, 2.0), neighbor(2, 2f, 1, 3.0)), Weightings.Uniform) should be(Seq(2.0, 3.0))
    }

    "divide the weight of every neighbor by its distance with distance weighting" in {
      Votes(Seq(neighbor(1, 0.5f, 0, 2.0), neighbor(2, 2f, 1, 3.0)), Weightings.Distance) should be(Seq(4.0, 1.5))
    }

    "only let neighbors at distance 0 vote when there are any" in {
      Votes(Seq(neighbor(1, 0f, 0, 2.0), neighbor(2, 1f, 1), neighbor(3, 0f, 1)), Weightings.Distance) should be(
        Seq(2.0, 0.0, 1.0)
      )
    }

    "reject a negative distance with distance weighting" in {
      val exception = intercept[IllegalArgumentException] {
        Votes(Seq(neighbor(1, -0.5f, 0)), Weightings.Distance)
      }
      exception.getMessage should be(
        "Weighting distance needs distances of at least 0, but a neighbor is at distance -0.5."
      )
    }
  }

  "ClassificationResultMapper" should {

    val mapper = new ClassificationResultMapper[Int, Float](3, Weightings.Uniform, false, true, true)

    "append the votes, probabilities and the class with the most votes" in {
      mapper.map(query, Seq(neighbor(1, 0.1f, 2), neighbor(2, 0.2f, 0), neighbor(3, 0.3f, 2))) should be(
        Seq(Vectors.dense(1, 0, 2), Vectors.dense(1.0 / 3, 0, 2.0 / 3), 2.0)
      )
    }

    "predict the class of the nearest neighbor among the classes that tie" in {
      mapper.map(query, Seq(neighbor(1, 0.1f, 1), neighbor(2, 0.2f, 0))).last should be(1.0)
      mapper.map(query, Seq(neighbor(1, 0.1f, 0), neighbor(2, 0.2f, 1))).last should be(0.0)
    }

    "append nulls when the neighbors cast no votes" in {
      mapper.map(query, Seq.empty) should be(Seq(null, null, null))
      mapper.map(query, Seq(neighbor(1, 0.1f, 1, weight = 0.0))) should be(Seq(null, null, null))
    }

    "append only the requested columns, after the neighbors" in {
      val neighbors = Seq(neighbor(1, 0.1f, 1))

      new ClassificationResultMapper[Int, Float](2, Weightings.Uniform, true, false, false)
        .map(query, neighbors) should be(
        Seq(Seq(Row(1, 0.1f)), 1.0)
      )
    }

    "reject a label that is not a class of the model" in {
      val exception = intercept[IllegalStateException](mapper.map(query, Seq(neighbor(7, 0.1f, 3))))
      exception.getMessage should be("Neighbor 7 has label 3.0, but the model has 3 classes.")
    }
  }

  "RegressionResultMapper" should {

    "append the mean of the labels weighted by the votes" in {
      val neighbors = Seq(neighbor(1, 1f, 1.0, 1.0), neighbor(2, 2f, 4.0, 2.0))

      new RegressionResultMapper[Int, Float](Weightings.Uniform, false).map(query, neighbors) should be(Seq(3.0))
      new RegressionResultMapper[Int, Float](Weightings.Distance, false).map(query, neighbors) should be(Seq(2.5))
    }

    "append null when the neighbors cast no votes" in {
      new RegressionResultMapper[Int, Float](Weightings.Uniform, true).map(query, Seq.empty) should be(
        Seq(Seq.empty, null)
      )
    }
  }
}
