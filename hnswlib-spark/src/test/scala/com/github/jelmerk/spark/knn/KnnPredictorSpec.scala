package com.github.jelmerk.spark.knn

import java.io.File

import com.github.jelmerk.TestHelpers._
import com.github.jelmerk.spark.SharedSparkContext
import com.github.jelmerk.spark.knn.bruteforce.{
  BruteForceClassificationModel,
  BruteForceClassifier,
  BruteForceRegressionModel,
  BruteForceRegressor
}
import com.github.jelmerk.spark.knn.hnsw.{HnswClassificationModel, HnswClassifier, HnswRegressionModel, HnswRegressor}
import com.github.jelmerk.spark.util.PipelineModels
import org.apache.spark.SparkConf
import org.apache.spark.ml.Pipeline
import org.apache.spark.ml.attribute.NominalAttribute
import org.apache.spark.ml.evaluation.{MulticlassClassificationEvaluator, RegressionEvaluator}
import org.apache.spark.ml.feature.StringIndexer
import org.apache.spark.ml.linalg.{Vector, Vectors}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions.{col, lit, when}
import org.scalatest.matchers.should.Matchers._
import org.scalatest.wordspec.AnyWordSpec

case class PredictorRow(id: Int, vector: Array[Float], label: Double, weight: Double = 1.0)

case class StringLabelRow(id: Int, vector: Array[Float], category: String)

class KnnPredictorSpec extends AnyWordSpec with SharedSparkContext {

  import spark.implicits._

  override def conf: SparkConf = super.conf
    .set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
    .set("spark.kryo.registrator", "com.github.jelmerk.spark.HnswLibKryoRegistrator")

  private type AnyClassifier = KnnClassifier[T] forSome { type T <: KnnClassificationModel[T] }
  private type AnyRegressor  = KnnRegressor[T] forSome { type T <: KnnRegressionModel[T] }

  private val classifiers: Seq[(String, () => AnyClassifier)] =
    Seq[(String, () => AnyClassifier)](
      ("HnswClassifier", () => new HnswClassifier()),
      ("BruteForceClassifier", () => new BruteForceClassifier())
    )

  private val regressors: Seq[(String, () => AnyRegressor)] =
    Seq[(String, () => AnyRegressor)](
      ("HnswRegressor", () => new HnswRegressor()),
      ("BruteForceRegressor", () => new BruteForceRegressor())
    )

  private def configure[T <: KnnPredictor[_]](predictor: T): T = {
    predictor
      .setIdentifierCol("id")
      .setFeaturesCol("vector")
      .setDistanceFunction("euclidean")
      .setNumPartitions(2)
      .setNumThreads(1)
      .setK(3)
    predictor
  }

  private lazy val clusters = Seq(
    PredictorRow(1, Array(0f, 0f), 0),
    PredictorRow(2, Array(0f, 1f), 0),
    PredictorRow(3, Array(1f, 0f), 0),
    PredictorRow(4, Array(10f, 10f), 1),
    PredictorRow(5, Array(10f, 11f), 1),
    PredictorRow(6, Array(11f, 10f), 1)
  ).toDF()

  private lazy val clusterQueries = Seq(
    PredictorRow(7, Array(0.5f, 0.5f), 0),
    PredictorRow(8, Array(10.5f, 10.5f), 1)
  ).toDF()

  private lazy val nearMinority = Seq(
    PredictorRow(1, Array(0f, 0f), 1),
    PredictorRow(2, Array(3f, 0f), 0),
    PredictorRow(3, Array(-3f, 0f), 0)
  ).toDF()

  private lazy val nearMinorityQuery = Seq(PredictorRow(9, Array(0.5f, 0f), 1)).toDF()

  private def predictions(df: DataFrame): Map[Int, Any] =
    df.select("id", "prediction").collect().map(row => row.getInt(0) -> row.get(1)).toMap

  classifiers.foreach { case (name, newClassifier) =>
    def classifier: AnyClassifier = configure(newClassifier())

    name should {

      "predict the class most neighbors have" in {
        withResource(classifier.fit(clusters)) { model =>
          model.numClasses should be(2)

          val result = model.transform(clusterQueries).orderBy("id").collect()

          result.map(_.getAs[Vector]("rawPrediction")) should be(Seq(Vectors.dense(3, 0), Vectors.dense(0, 3)))
          result.map(_.getAs[Vector]("probability")) should be(Seq(Vectors.dense(1, 0), Vectors.dense(0, 1)))
          result.map(_.getAs[Double]("prediction")) should be(Seq(0.0, 1.0))
        }
      }

      "be evaluated with the Spark evaluators" in {
        withResource(classifier.fit(clusters)) { model =>
          new MulticlassClassificationEvaluator()
            .setMetricName("accuracy")
            .evaluate(
              model.transform(clusterQueries)
            ) should be(1.0)
        }
      }

      "weight the votes by distance" in {
        withResource(classifier.fit(nearMinority)) { model =>
          predictions(model.transform(nearMinorityQuery)) should be(Map(9 -> 0.0))
          predictions(model.setWeighting("distance").transform(nearMinorityQuery)) should be(Map(9 -> 1.0))
        }
      }

      "weight the votes by instance weight" in {
        val weighted = nearMinority.withColumn("weight", col("label") * 3 + 1)

        withResource(classifier.setWeightCol("weight").fit(weighted)) { model =>
          predictions(model.transform(nearMinorityQuery)) should be(Map(9 -> 1.0))
        }
      }

      "leave the query out of its neighbors" in {
        withResource(classifier.setK(2).fit(nearMinority)) { model =>
          predictions(model.transform(nearMinority)).apply(1) should be(1.0)
          predictions(model.setQueryIdentifierCol("id").transform(nearMinority)).apply(1) should be(0.0)
        }
      }

      "output the neighbors and only the requested columns" in {
        withResource(classifier.setNeighborsCol("neighbors").setProbabilityCol("").fit(clusters)) { model =>
          val result = model.transform(clusterQueries.select("id", "vector"))

          result.columns should be(Seq("id", "vector", "neighbors", "rawPrediction", "prediction"))
          result.filter(col("id") === 7).select("neighbors.neighbor").head().getSeq[Int](0).sorted should be(
            Seq(1, 2, 3)
          )
        }
      }

      "take the number of classes from the label metadata" in {
        val labeled = clusters.withColumn(
          "label",
          col("label").as("label", NominalAttribute.defaultAttr.withNumValues(4).toMetadata())
        )

        withResource(classifier.fit(labeled)) { model =>
          model.numClasses should be(4)
          model.transform(clusterQueries).head().getAs[Vector]("rawPrediction").size should be(4)
        }
      }

      "predict string labels indexed in a pipeline" in {
        val items = Seq(
          StringLabelRow(1, Array(0f, 0f), "small"),
          StringLabelRow(2, Array(0f, 1f), "small"),
          StringLabelRow(3, Array(10f, 10f), "large"),
          StringLabelRow(4, Array(10f, 11f), "large")
        ).toDF()

        val pipeline = new Pipeline().setStages(
          Array(new StringIndexer().setInputCol("category").setOutputCol("label"), classifier.setK(2))
        )

        val model = pipeline.fit(items)
        withResource(PipelineModels.closeable(model)) { _ =>
          new MulticlassClassificationEvaluator()
            .setMetricName("accuracy")
            .evaluate(
              model.transform(items)
            ) should be(1.0)
        }
      }

      "keep its params when it is saved and loaded" in {
        withTempFolder { folder =>
          val path = new File(folder, "model").getCanonicalPath

          withResource(classifier.setWeighting("distance").setQueryIdentifierCol("id").fit(nearMinority)) { model =>
            model.write.save(path)
          }

          val loaded =
            if (name.startsWith("Hnsw")) HnswClassificationModel.load(path)
            else BruteForceClassificationModel.load(path)

          withResource(loaded) { model =>
            model.numClasses should be(2)
            model.getWeighting should be("distance")
            model.getQueryIdentifierCol should be("id")
            predictions(model.transform(nearMinorityQuery)) should be(Map(9 -> 1.0))
          }
        }
      }

      "keep the classes of the initial model" in {
        withTempFolder { folder =>
          val path = new File(folder, "model").getCanonicalPath

          withResource(classifier.fit(clusters))(_.write.save(path))

          val newItems = Seq(PredictorRow(10, Array(20f, 20f), 0)).toDF()

          withResource(classifier.setInitialModelPath(path).fit(newItems)) { model =>
            model.numClasses should be(2)
          }

          val newClass = Seq(PredictorRow(10, Array(20f, 20f), 2)).toDF()

          withResource(classifier.setInitialModelPath(path).fit(newClass)) { model =>
            model.numClasses should be(3)
          }
        }
      }

      "reject labels that are not class indices" in {
        val exception = intercept[IllegalArgumentException] {
          classifier.fit(clusters.withColumn("label", col("label") - 0.5)).close()
        }
        exception.getMessage should be(
          "Label column label holds 6 labels that are not class indices. " +
            "Class indices are integers from 0, use StringIndexer to create them."
        )
      }

      "reject missing labels" in {
        val exception = intercept[IllegalArgumentException] {
          classifier
            .fit(clusters.withColumn("label", when(col("id") <= 3, lit(Double.NaN)).otherwise(col("label"))))
            .close()
        }
        exception.getMessage should be("Label column label holds 3 labels that are null or NaN.")
      }

      "reject negative weights" in {
        val exception = intercept[IllegalArgumentException] {
          classifier.setWeightCol("weight").fit(clusters.withColumn("weight", col("weight") - 2)).close()
        }
        exception.getMessage should be("Weight column weight holds 6 weights that are null, NaN or negative.")
      }

      "reject distance weighting with the inner product" in {
        val exception = intercept[IllegalArgumentException] {
          classifier.setDistanceFunction("inner-product").setWeighting("distance").fit(clusters).close()
        }
        exception.getMessage should be(
          "Weighting distance cannot be used with distance function inner-product, because its distances can be " +
            "negative."
        )
      }

      "reject an output column that is used twice" in {
        withResource(classifier.fit(clusters)) { model =>
          val exception = intercept[IllegalArgumentException] {
            model.setProbabilityCol("prediction").transform(clusterQueries)
          }
          exception.getMessage should be("Output column prediction is used for more than one output.")
        }
      }
    }
  }

  regressors.foreach { case (name, newRegressor) =>
    def regressor: AnyRegressor = configure(newRegressor())

    lazy val line = Seq(
      PredictorRow(1, Array(0f), 0.0),
      PredictorRow(2, Array(1f), 10.0),
      PredictorRow(3, Array(3f), 30.0),
      PredictorRow(4, Array(100f), 1000.0)
    ).toDF()

    lazy val lineQuery = Seq(PredictorRow(5, Array(0.5f), 5.0)).toDF()

    val distanceWeightedMean = (0.0 / 0.5 + 10.0 / 0.5 + 30.0 / 2.5) / (1 / 0.5 + 1 / 0.5 + 1 / 2.5)

    name should {

      "predict the mean label of the neighbors" in {
        withResource(regressor.fit(line)) { model =>
          predictions(model.transform(lineQuery)) should be(Map(5 -> 40.0 / 3))
          predictions(model.setWeighting("distance").transform(lineQuery)).apply(5).asInstanceOf[Double] should be(
            distanceWeightedMean +- 1e-9
          )
        }
      }

      "be evaluated with the Spark evaluators" in {
        withResource(regressor.setK(1).fit(line)) { model =>
          new RegressionEvaluator()
            .setMetricName("rmse")
            .evaluate(
              model.setQueryIdentifierCol("id").transform(line.filter(col("id") < 4))
            ) should be(math.sqrt((100.0 + 100.0 + 400.0) / 3) +- 1e-9)
        }
      }

      "keep its params when it is saved and loaded" in {
        withTempFolder { folder =>
          val path = new File(folder, "model").getCanonicalPath

          withResource(regressor.setWeighting("distance").fit(line))(_.write.save(path))

          val loaded =
            if (name.startsWith("Hnsw")) HnswRegressionModel.load(path) else BruteForceRegressionModel.load(path)

          withResource(loaded) { model =>
            model.getWeighting should be("distance")
            predictions(model.transform(lineQuery)).apply(5).asInstanceOf[Double] should be(
              distanceWeightedMean +- 1e-9
            )
          }
        }
      }

      "reject missing labels" in {
        val exception = intercept[IllegalArgumentException] {
          regressor.fit(line.withColumn("label", when(col("id") === 1, lit(null)).otherwise(col("label")))).close()
        }
        exception.getMessage should be("Label column label holds 1 labels that are null or NaN.")
      }
    }
  }

  "A similarity model" should {

    "reject a query identifier column of another type than the identifiers in the index" in {
      val similarity = new hnsw.HnswSimilarity()
        .setIdentifierCol("id")
        .setFeaturesCol("vector")
        .setNumPartitions(2)
        .setNumThreads(1)

      withResource(similarity.fit(clusters)) { model =>
        val exception = intercept[IllegalArgumentException] {
          model.setQueryIdentifierCol("label").transform(clusterQueries)
        }
        exception.getMessage should be(
          "Column label is of type double but the index holds identifiers of type int."
        )
      }
    }

    "leave the query out of its neighbors" in {
      val similarity = new hnsw.HnswSimilarity()
        .setIdentifierCol("id")
        .setFeaturesCol("vector")
        .setNumPartitions(2)
        .setNumThreads(1)
        .setDistanceFunction("euclidean")
        .setK(2)
        .setQueryIdentifierCol("id")

      withResource(similarity.fit(clusters)) { model =>
        val neighbors = model
          .transform(clusters.filter(col("id") === 1))
          .select("prediction.neighbor")
          .head()
          .getSeq[Int](0)

        neighbors should contain theSameElementsAs Seq(2, 3)
      }
    }
  }
}
