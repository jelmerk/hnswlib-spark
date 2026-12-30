package com.github.jelmerk.spark.knn

import com.github.jelmerk.spark.{HnswLibConf, SharedSparkContext}
import com.github.jelmerk.spark.knn.hnsw.HnswSimilarity
import org.apache.spark.SparkConf
import org.apache.spark.sql.DataFrame
import org.scalatest.concurrent.Eventually._
import org.scalatest.matchers.should.Matchers._
import org.scalatest.time.{Seconds, Span}
import org.scalatest.wordspec.AnyWordSpec

case class StartTimeoutRow(id: Int, vector: Array[Float])

class ServingStartTimeoutSpec extends AnyWordSpec with SharedSparkContext {

  import spark.implicits._

  override def conf: SparkConf = super.conf.set(HnswLibConf.ServingStartTimeout.key, "3s")

  private lazy val items: DataFrame =
    (0 until 20).map(i => StartTimeoutRow(i, Array(i.toFloat, (i % 3).toFloat))).toDF()

  private def activeJobs: Int = spark.sparkContext.statusTracker.getActiveJobIds().length

  private def similarity: HnswSimilarity = new HnswSimilarity()
    .setIdentifierCol("id")
    .setFeaturesCol("vector")
    .setDistanceFunction("euclidean")
    .setNumThreads(spark.sparkContext.defaultParallelism)

  private def fitShouldFail(similarity: HnswSimilarity, expectedMessage: String): Unit = {
    val before = activeJobs

    val exception = the[IllegalStateException] thrownBy similarity.fit(items)
    exception.getMessage should startWith(expectedMessage)

    eventually(timeout(Span(30, Seconds))) {
      activeJobs should be(before)
    }
  }

  "Fitting a model" should {

    "fail when the cluster cannot run all of its index servers at the same time" in {
      fitShouldFail(similarity.setNumPartitions(2), "1 of 2 index servers could not start within 3 seconds")
    }

    "fail when the cluster cannot run all replicas of its index servers at the same time" in {
      fitShouldFail(
        similarity.setNumPartitions(1).setNumReplicas(1),
        "1 of 2 index servers could not start within 3 seconds"
      )
    }
  }
}
