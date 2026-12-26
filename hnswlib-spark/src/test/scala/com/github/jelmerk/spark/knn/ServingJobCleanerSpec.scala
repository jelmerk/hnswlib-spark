package com.github.jelmerk.spark.knn

import com.github.jelmerk.spark.SharedSparkContext
import com.github.jelmerk.spark.knn.hnsw.HnswSimilarity
import org.apache.spark.sql.DataFrame
import org.scalatest.concurrent.Eventually._
import org.scalatest.matchers.should.Matchers._
import org.scalatest.time.{Seconds, Span}
import org.scalatest.wordspec.AnyWordSpec

case class CleanerRow(id: Int, vector: Array[Float])

class ServingJobCleanerSpec extends AnyWordSpec with SharedSparkContext {

  import spark.implicits._

  private lazy val items: DataFrame =
    (0 until 20).map(i => CleanerRow(i, Array(i.toFloat, (i % 3).toFloat))).toDF()

  private def similarity: HnswSimilarity = new HnswSimilarity()
    .setIdentifierCol("id")
    .setFeaturesCol("vector")
    .setDistanceFunction("euclidean")
    .setNumPartitions(2)
    .setNumThreads(1)

  private def activeJobs: Int = spark.sparkContext.statusTracker.getActiveJobIds().length

  private def collectGarbage(): Unit = {
    System.gc()
    Thread.sleep(100)
  }

  private def fitWithoutClosing(): Unit = {
    similarity.fit(items)
    ()
  }

  private def transformWithoutClosing(): DataFrame = similarity.fit(items).transform(items)

  "A model" should {

    "stop its index servers when it is garbage collected without being closed" in {
      val before = activeJobs

      fitWithoutClosing()
      activeJobs should be(before + 1)

      eventually(timeout(Span(60, Seconds))) {
        collectGarbage()
        activeJobs should be(before)
      }
    }

    "keep its index servers while a dataset it transformed can still be computed" in {
      val before = activeJobs

      var transformed: DataFrame = transformWithoutClosing()
      (1 to 10).foreach(_ => collectGarbage())

      activeJobs should be(before + 1)
      transformed.count() should be(20)

      transformed = null

      eventually(timeout(Span(60, Seconds))) {
        collectGarbage()
        activeJobs should be(before)
      }
    }
  }
}
