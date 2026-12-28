package com.github.jelmerk.spark.knn

import java.io.File

import com.github.jelmerk.TestHelpers._
import com.github.jelmerk.index.{Neighbor => IndexNeighbor, ResultMapper}
import com.github.jelmerk.spark.SharedSparkContext
import com.github.jelmerk.spark.knn.hnsw.{HnswSimilarity, HnswSimilarityModel, HnswSimilarityModelImpl, OutputRow}
import org.apache.spark.SparkConf
import org.apache.spark.ml.util.Identifiable
import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.expressions.GenericRowWithSchema
import org.apache.spark.sql.functions.sum
import org.apache.spark.sql.types.{ArrayType, FloatType, StructType}
import org.scalatest.matchers.should.Matchers._
import org.scalatest.wordspec.AnyWordSpec

class LabeledHnswSimilarity(uid: String, weightCol: Option[String]) extends HnswSimilarity(uid) {

  def this(weightCol: Option[String]) = this(Identifiable.randomUID("labeled_hnsw"), weightCol)

  override protected def labelColumns: Option[LabelColumns] = Some(LabelColumns("label", weightCol))
}

object LabelsResultMapper extends ResultMapper[Int, Float] {

  override def includeLabels: Boolean = true

  override def map(query: Row, neighbors: scala.collection.Seq[IndexNeighbor[Int, Float]]): scala.collection.Seq[Any] =
    Seq(neighbors.map(neighbor => (neighbor.id, neighbor.label, neighbor.weight)))
}

case class LabeledRow(id: Int, vector: Array[Float], label: Int, weight: Double)

class LabeledIndexSpec extends AnyWordSpec with SharedSparkContext {

  import spark.implicits._

  override def conf: SparkConf = super.conf
    .set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
    .set("spark.kryo.registrator", "com.github.jelmerk.spark.HnswLibKryoRegistrator")

  private def configure(similarity: HnswSimilarity): HnswSimilarity = similarity
    .setPredictionCol("neighbors")
    .setIdentifierCol("id")
    .setFeaturesCol("vector")
    .setDistanceFunction("euclidean")
    .setNumPartitions(2)
    .setNumThreads(1)

  private def labeled(weightCol: Option[String] = Some("weight")): HnswSimilarity =
    configure(new LabeledHnswSimilarity(weightCol))

  private lazy val items = Seq(
    LabeledRow(1, Array(0f, 0f), 0, 1.5),
    LabeledRow(2, Array(1f, 0f), 1, 2.5),
    LabeledRow(3, Array(5f, 0f), 2, 3.5)
  ).toDF()

  private def labeledNeighbors(model: HnswSimilarityModel, k: Int = 3): scala.collection.Seq[(Int, Double, Double)] = {
    val impl   = model.asInstanceOf[HnswSimilarityModelImpl[Int, Array[Float], IntFloatArrayIndexItem, Float]]
    val client = impl.clientFactory.create(impl.indexAddresses, impl.servingJob.security)
    try {
      val query = new GenericRowWithSchema(Array(Seq(0f, 0f)), new StructType().add("vector", ArrayType(FloatType)))
      client.search("vector", None, None, Seq(query), k, LabelsResultMapper).next().getSeq[(Int, Double, Double)](1)
    } finally {
      client.shutdown()
    }
  }

  "An index fitted with labels" should {

    "return the label and weight of every neighbor from every replica" in {
      withResource(labeled().setNumReplicas(1).fit(items)) { model =>
        model.getHasLabels should be(true)

        (0 until 4).foreach { _ =>
          labeledNeighbors(model) should be(Seq((1, 0.0, 1.5), (2, 1.0, 2.5), (3, 2.0, 3.5)))
        }
      }
    }

    "give every neighbor weight 1 without a weight column" in {
      withResource(labeled(weightCol = None).fit(items.drop("weight"))) { model =>
        labeledNeighbors(model) should be(Seq((1, 0.0, 1.0), (2, 1.0, 1.0), (3, 2.0, 1.0)))
      }
    }

    "find similar items like an index without labels" in {
      withResource(labeled().setK(2).fit(items)) { model =>
        val neighbors = model
          .transform(items.select("id", "vector"))
          .as[OutputRow[Int, Array[Float], Float]]
          .collect()
          .map(row => row.id -> row.neighbors.map(_.neighbor))
          .toMap

        neighbors should be(Map(1 -> Seq(1, 2), 2 -> Seq(2, 1), 3 -> Seq(3, 2)))
      }
    }

    "keep its labels when it is saved and loaded" in {
      withTempFolder { folder =>
        val path = new File(folder, "model").getCanonicalPath

        withResource(labeled().fit(items))(_.write.save(path))

        withResource(HnswSimilarityModel.load(path)) { model =>
          model.getHasLabels should be(true)
          labeledNeighbors(model) should be(Seq((1, 0.0, 1.5), (2, 1.0, 2.5), (3, 2.0, 3.5)))
        }
      }
    }

    "add and replace the labels of the initial model" in {
      withTempFolder { folder =>
        val path = new File(folder, "model").getCanonicalPath

        withResource(labeled(weightCol = None).fit(items.drop("weight")))(_.write.save(path))

        val newItems = Seq(LabeledRow(2, Array(1f, 0f), 7, 9.0), LabeledRow(4, Array(6f, 0f), 3, 1.0)).toDF()

        withResource(labeled().setInitialModelPath(path).fit(newItems)) { model =>
          labeledNeighbors(model, k = 4) should be(Seq((1, 0.0, 1.0), (2, 7.0, 9.0), (3, 2.0, 1.0), (4, 3.0, 1.0)))
        }
      }
    }

    "reject a refit without labels" in {
      withTempFolder { folder =>
        val path = new File(folder, "model").getCanonicalPath

        withResource(labeled().fit(items))(_.write.save(path))

        val exception = intercept[IllegalArgumentException] {
          configure(new HnswSimilarity()).setInitialModelPath(path).fit(items).close()
        }
        exception.getMessage should be("The initial model holds labels, so the items must have labels too.")
      }
    }

    "report the memory its labels use" in {
      def ramBytesUsed(model: HnswSimilarityModel): Long =
        model.partitionSummaries().agg(sum("ramBytesUsed")).head().getLong(0)

      val withoutLabels = withResource(configure(new HnswSimilarity()).fit(items))(ramBytesUsed)
      val withLabels    = withResource(labeled().fit(items))(ramBytesUsed)

      withLabels should be > withoutLabels
    }
  }

  "An index fitted without labels" should {

    "reject a refit with labels" in {
      withTempFolder { folder =>
        val path = new File(folder, "model").getCanonicalPath

        withResource(configure(new HnswSimilarity()).fit(items))(_.write.save(path))

        val exception = intercept[IllegalArgumentException] {
          labeled().setInitialModelPath(path).fit(items).close()
        }
        exception.getMessage should be("The initial model holds no labels, so the items cannot have labels.")
      }
    }

    "fail a search for labels" in {
      withResource(configure(new HnswSimilarity()).fit(items)) { model =>
        model.getHasLabels should be(false)

        val exception = intercept[Exception](labeledNeighbors(model))
        exception.getMessage should include("The index holds no labels.")
      }
    }
  }
}
