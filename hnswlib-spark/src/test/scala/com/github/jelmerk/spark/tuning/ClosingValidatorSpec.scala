package com.github.jelmerk.spark.tuning

import java.io.File

import com.github.jelmerk.TestHelpers._
import com.github.jelmerk.spark.SharedSparkContext
import com.github.jelmerk.spark.knn.hnsw.{HnswClassificationModel, HnswClassifier}
import com.github.jelmerk.spark.util.PipelineModels
import org.apache.spark.SparkConf
import org.apache.spark.ml.{Pipeline, PipelineModel}
import org.apache.spark.ml.evaluation.MulticlassClassificationEvaluator
import org.apache.spark.ml.tuning.{CrossValidator, ParamGridBuilder, TrainValidationSplit}
import org.apache.spark.sql.DataFrame
import org.scalatest.concurrent.Eventually._
import org.scalatest.matchers.should.Matchers._
import org.scalatest.time.{Seconds, Span}
import org.scalatest.wordspec.AnyWordSpec

case class TuningRow(id: Int, vector: Array[Float], label: Double)

class ClosingValidatorSpec extends AnyWordSpec with SharedSparkContext {

  import spark.implicits._

  override def conf: SparkConf = super.conf
    .set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
    .set("spark.kryo.registrator", "com.github.jelmerk.spark.HnswLibKryoRegistrator")

  private lazy val items: DataFrame = (0 until 40)
    .map { i =>
      val offset = if (i % 2 == 0) 0f else 10f
      TuningRow(i, Array(offset + (i % 5) * 0.1f, offset + (i % 7) * 0.1f), (i % 2).toDouble)
    }
    .toDF()

  private def classifier: HnswClassifier = new HnswClassifier()
    .setIdentifierCol("id")
    .setFeaturesCol("vector")
    .setDistanceFunction("euclidean")
    .setNumPartitions(1)
    .setNumThreads(1)

  private val evaluator = new MulticlassClassificationEvaluator().setMetricName("accuracy")

  private def activeJobs: Int = spark.sparkContext.statusTracker.getActiveJobIds().length

  private def eventuallyActiveJobs(expected: Int): Unit =
    eventually(timeout(Span(30, Seconds))) {
      activeJobs should be(expected)
    }

  "ClosingCrossValidator" should {

    "leave only the best model serving" in {
      val estimator = classifier
      val grid      = new ParamGridBuilder().addGrid(estimator.k, Array(1, 3, 5)).build()

      val validator = new ClosingCrossValidator()
        .setEstimator(estimator)
        .setEstimatorParamMaps(grid)
        .setEvaluator(evaluator)
        .setNumFolds(2)

      val before = activeJobs
      val model  = validator.fit(items)

      try {
        eventuallyActiveJobs(before + 1)
        model.bestModel shouldBe a[HnswClassificationModel]
        model.getEstimator should be theSameInstanceAs estimator
        model.avgMetrics.length should be(3)
        evaluator.evaluate(model.transform(items)) should be(1.0)
      } finally {
        model.bestModel.asInstanceOf[HnswClassificationModel].close()
      }

      eventuallyActiveJobs(before)
    }

    "close the models of pipelines" in {
      val estimator = classifier
      val pipeline  = new Pipeline().setStages(Array(estimator))
      val grid      = new ParamGridBuilder().addGrid(estimator.k, Array(1, 3)).build()

      val validator = new ClosingCrossValidator()
        .setEstimator(pipeline)
        .setEstimatorParamMaps(grid)
        .setEvaluator(evaluator)
        .setNumFolds(2)

      val before = activeJobs
      val model  = validator.fit(items)

      try {
        eventuallyActiveJobs(before + 1)
      } finally {
        PipelineModels.closeable(model.bestModel.asInstanceOf[PipelineModel]).close()
      }

      eventuallyActiveJobs(before)
    }

    "close the last fitted model when fitting fails" in {
      val estimator = classifier.setWeighting("distance")
      val grid      = new ParamGridBuilder()
        .addGrid(estimator.distanceFunction, Array("euclidean", "inner-product"))
        .build()

      val validator = new ClosingCrossValidator()
        .setEstimator(estimator)
        .setEstimatorParamMaps(grid)
        .setEvaluator(evaluator)
        .setNumFolds(2)

      val before = activeJobs

      an[Exception] should be thrownBy validator.fit(items)

      eventuallyActiveJobs(before)
    }

    "reject a parallelism other than 1" in {
      val validator = new ClosingCrossValidator()
        .setEstimator(classifier)
        .setEstimatorParamMaps(new ParamGridBuilder().build())
        .setEvaluator(evaluator)
        .setParallelism(2)

      val exception = intercept[IllegalArgumentException](validator.fit(items))
      exception.getMessage should be(
        "Parallelism must be 1, because every model is closed before the next one is fitted, but it is 2."
      )
    }

    "reject collecting sub models" in {
      val validator = new ClosingCrossValidator()
        .setEstimator(classifier)
        .setEstimatorParamMaps(new ParamGridBuilder().build())
        .setEvaluator(evaluator)
        .setCollectSubModels(true)

      val exception = intercept[IllegalArgumentException](validator.fit(items))
      exception.getMessage should be(
        "Sub models cannot be collected, because every model is closed before the next one is fitted."
      )
    }

    "be saved as a cross validator" in {
      withTempFolder { folder =>
        val path      = new File(folder, "validator").getCanonicalPath
        val estimator = classifier

        new ClosingCrossValidator()
          .setEstimator(estimator)
          .setEstimatorParamMaps(new ParamGridBuilder().addGrid(estimator.k, Array(1, 3)).build())
          .setEvaluator(evaluator)
          .setNumFolds(4)
          .write
          .save(path)

        CrossValidator.load(path).getNumFolds should be(4)

        val loaded = ClosingCrossValidator.load(path)
        loaded.getNumFolds should be(4)
        loaded.getEstimatorParamMaps.length should be(2)
      }
    }
  }

  "ClosingTrainValidationSplit" should {

    "leave only the best model serving" in {
      val estimator = classifier
      val grid      = new ParamGridBuilder().addGrid(estimator.k, Array(1, 3, 5)).build()

      val validator = new ClosingTrainValidationSplit()
        .setEstimator(estimator)
        .setEstimatorParamMaps(grid)
        .setEvaluator(evaluator)

      val before = activeJobs
      val model  = validator.fit(items)

      try {
        eventuallyActiveJobs(before + 1)
        model.getEstimator should be theSameInstanceAs estimator
        model.validationMetrics.length should be(3)
      } finally {
        model.bestModel.asInstanceOf[HnswClassificationModel].close()
      }

      eventuallyActiveJobs(before)
    }

    "be saved as a train validation split" in {
      withTempFolder { folder =>
        val path = new File(folder, "validator").getCanonicalPath

        new ClosingTrainValidationSplit()
          .setEstimator(classifier)
          .setEstimatorParamMaps(new ParamGridBuilder().build())
          .setEvaluator(evaluator)
          .setTrainRatio(0.5)
          .write
          .save(path)

        TrainValidationSplit.load(path).getTrainRatio should be(0.5)
        ClosingTrainValidationSplit.load(path).getTrainRatio should be(0.5)
      }
    }
  }
}
