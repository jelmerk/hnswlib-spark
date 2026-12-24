package com.github.jelmerk.spark.knn.hnsw

import java.io.File
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}

import scala.concurrent.Await
import scala.concurrent.duration._

import com.github.jelmerk.TestHelpers._
import com.github.jelmerk.hnswlib.scala.hnsw.HnswIndex
import com.github.jelmerk.index.PartitionSummary
import com.github.jelmerk.spark.SharedSparkContext
import com.github.jelmerk.spark.knn.{
  floatArrayDistanceFunction,
  IntFloatArrayIndexItem,
  IntFloatArrayIndexItemSerializer,
  IntSerializer
}
import org.apache.spark.SparkConf
import org.apache.spark.ml.linalg.{DenseVector, SparseVector, Vectors}
import org.apache.spark.ml.param.ParamMap
import org.scalatest.concurrent.Eventually._
import org.scalatest.matchers.should.Matchers._
import org.scalatest.time.{Seconds, Span}
import org.scalatest.wordspec.AnyWordSpec

class HnswSimilaritySpec extends AnyWordSpec with SharedSparkContext {

  import spark.implicits._

  override def conf: SparkConf = super.conf
    .set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
    .set("spark.kryo.registrator", "com.github.jelmerk.spark.HnswLibKryoRegistrator")
    .set("spark.speculation", "false")
    .set("spark.ui.enabled", "true")

  private val hnsw = new HnswSimilarity()
    .setIdentifierCol("id")
    .setFeaturesCol("vector")
    .setNumPartitions(2)
    .setNumReplicas(0)
    .setNumThreads(1)
    .setK(10)
    .setPredictionCol("neighbors")

  "HnswSimilarity" should {

    "query pre-partitioned data" in {

      val similarity = hnsw
        .copy(ParamMap.empty)
        .setPartitionCol("partition")
        .setQueryPartitionsCol("partitions")

      val indexItems = Seq(
        PrePartitionedInputRow(partition = 0, id = 1000000, vector = Vectors.dense(0.0110, 0.2341)),
        PrePartitionedInputRow(partition = 0, id = 2000000, vector = Vectors.dense(0.2300, 0.3891)),
        PrePartitionedInputRow(partition = 1, id = 3000000, vector = Vectors.dense(0.4300, 0.9891))
      ).toDF()

      withResource(similarity.fit(indexItems)) { model =>
        val queries = Seq(QueryRow(partitions = Seq(0), id = 123, vector = Vectors.dense(0.2400, 0.3891))).toDF()

        val result = model
          .transform(queries)
          .as[OutputRow[Int, DenseVector, Double]]
          .head()

        result.neighbors.size should be(2) // it couldn't see 3000000 because we only query partition 0

      }
    }

    "fail with a clear error when the index servers have stopped" in {
      val items = Seq(InputRow(1000000L, Vectors.dense(0.0110, 0.2341))).toDF()

      withResource(hnsw.fit(items)) { model =>
        spark.sparkContext.cancelJobGroup(model.servingJob.jobGroup)
        Await.ready(model.servingJob.job, 1.minute)

        val exception = intercept[IllegalStateException](model.transform(items))

        exception.getMessage should startWith("Index servers for this model stopped")
      }
    }

    "close a model and its copies together" in {
      val items = Seq(InputRow(1000000L, Vectors.dense(0.0110, 0.2341))).toDF()

      val model = hnsw.fit(items)
      val copy  = model.copy(ParamMap.empty).setK(1)

      copy.close()

      model.isClosed should be(true)
      the[IllegalStateException] thrownBy model.transform(items) should have message "Model is closed."
    }

    "stop the index servers before close returns" in {
      val items = Seq(InputRow(1000000L, Vectors.dense(0.0110, 0.2341))).toDF()

      hnsw.fit(items).close()

      spark.sparkContext.statusTracker.getActiveStageIds should be(empty)
    }

    "stop the index servers when fit is interrupted while waiting for them to register" in {
      val activeJobs = () => spark.sparkContext.statusTracker.getActiveJobIds()

      eventually(timeout(Span(60, Seconds)))(activeJobs() shouldBe empty)

      val numPartitions = Runtime.getRuntime.availableProcessors() + 1
      val items         = (1 to numPartitions * 2).map(id => InputRow(id, Array(id.toFloat, 1f))).toDF()
      val similarity    = hnsw.copy(ParamMap.empty).setNumPartitions(numPartitions)

      val fitting = new Thread(() =>
        try similarity.fit(items).close()
        catch { case _: InterruptedException => () }
      )
      fitting.start()

      eventually(timeout(Span(60, Seconds))) {
        val statusTracker = spark.sparkContext.statusTracker
        val runningTasks  = statusTracker.getActiveStageIds().flatMap(statusTracker.getStageInfo).map(_.numActiveTasks)
        runningTasks.sum should be(numPartitions - 1)
      }
      Thread.sleep(2000)

      fitting.interrupt()
      fitting.join(60000)

      eventually(timeout(Span(60, Seconds)))(activeJobs() shouldBe empty)
    }

    "index and query dense vectors" in {

      val items = Seq(
        InputRow(1000000L, Vectors.dense(0.0110, 0.2341)),
        InputRow(2000000L, Vectors.dense(0.2300, 0.3891)),
        InputRow(3000000L, Vectors.dense(0.4300, 0.9891))
      ).toDF()

      withResource(hnsw.fit(items)) { model =>
        val results = model
          .transform(items)
          .as[OutputRow[Long, DenseVector, Double]]
          .collect()
          .groupBy(_.id)
          .collect { case (id, Array(element)) => id -> element }

        results(1000000L).neighbors.map(_.neighbor) should be(Seq(1000000L, 3000000L, 2000000L))
        results(2000000L).neighbors.map(_.neighbor) should be(Seq(2000000L, 3000000L, 1000000L))
        results(3000000L).neighbors.map(_.neighbor) should be(Seq(3000000L, 2000000L, 1000000L))

      }
    }

    "index and query sparse vectors" in {
      val items = Seq(
        InputRow("1000000", Vectors.sparse(2, Array(0, 1), Array(0.0110, 0.2341))),
        InputRow("2000000", Vectors.sparse(2, Array(0, 1), Array(0.2300, 0.3891))),
        InputRow("3000000", Vectors.sparse(2, Array(0, 1), Array(0.4300, 0.9891)))
      ).toDF()

      withResource(hnsw.fit(items)) { model =>
        val results = model
          .transform(items)
          .as[OutputRow[String, SparseVector, Double]]
          .collect()
          .groupBy(_.id)
          .collect { case (id, Array(element)) => id -> element }

        results("1000000").neighbors.map(_.neighbor) should be(Seq("1000000", "3000000", "2000000"))
        results("2000000").neighbors.map(_.neighbor) should be(Seq("2000000", "3000000", "1000000"))
        results("3000000").neighbors.map(_.neighbor) should be(Seq("3000000", "2000000", "1000000"))

      }
    }

    "index and query float array vectors" in {

      val items = Seq(
        InputRow(1000000, Array(0.0110f, 0.2341f)),
        InputRow(2000000, Array(0.2300f, 0.3891f)),
        InputRow(3000000, Array(0.4300f, 0.9891f))
      ).toDF()

      withResource(hnsw.fit(items)) { model =>
        val results = model
          .transform(items)
          .as[OutputRow[Int, Array[Float], Float]]
          .collect()
          .groupBy(_.id)
          .collect { case (id, Array(element)) => id -> element }

        results(1000000).neighbors.map(_.neighbor) should be(Seq(1000000, 3000000, 2000000))
        results(2000000).neighbors.map(_.neighbor) should be(Seq(2000000, 3000000, 1000000))
        results(3000000).neighbors.map(_.neighbor) should be(Seq(3000000, 2000000, 1000000))

      }
    }

    "index and query double array vectors" in {
      val items = Seq(
        InputRow(1000000, Array(0.0110, 0.2341)),
        InputRow(2000000, Array(0.2300, 0.3891)),
        InputRow(3000000, Array(0.4300, 0.9891))
      ).toDF()

      withResource(hnsw.fit(items)) { model =>
        val results = model
          .transform(items)
          .as[OutputRow[Int, Array[Double], Double]]
          .collect()
          .groupBy(_.id)
          .collect { case (id, Array(element)) => id -> element }

        results(1000000).neighbors.map(_.neighbor) should be(Seq(1000000, 3000000, 2000000))
        results(2000000).neighbors.map(_.neighbor) should be(Seq(2000000, 3000000, 1000000))
        results(3000000).neighbors.map(_.neighbor) should be(Seq(3000000, 2000000, 1000000))

      }

    }

    "save and load hnsw" in {
      withTempFolder { folder =>
        val path = new File(folder, "hnsw")
        hnsw.write.overwrite().save(path.toString)

        val loadedHnsw = HnswSimilarity.read.load(path.toString)

        loadedHnsw.getIdentifierCol should be(hnsw.getIdentifierCol)
        loadedHnsw.getFeaturesCol should be(hnsw.getFeaturesCol)
      }
    }

    "save and load hnsw model" in {
      withTempFolder { folder =>
        val items = Seq(
          InputRow(1000000, Array(0.0110f, 0.2341f)),
          InputRow(2000000, Array(0.2300f, 0.3891f)),
          InputRow(3000000, Array(0.4300f, 0.9891f))
        ).toDF()

        val path = new File(folder, "model").getCanonicalPath

        withResource(hnsw.fit(items)) { model =>
          model.write.overwrite().save(path)
        }

        withResource(HnswSimilarityModel.load(path)) { model =>
          val query = InputRow(1000000, Array(0.0110f, 0.2341f))

          val queryItems = Seq(query).toDF()

          val result = model.transform(queryItems).as[OutputRow[Int, Array[Float], Float]].head()

          result.id should be(query.id)
          result.vector should be(query.vector)
          result.neighbors should be(
            Seq(Neighbor(1000000, 0.0f), Neighbor(3000000, 0.06521261f), Neighbor(2000000, 0.11621308f))
          )

        }
      }
    }

    "append to existing model" in {
      withTempFolder { folder =>
        val items = Seq(
          InputRow(1000000, Array(0.0110f, 0.2341f)),
          InputRow(2000000, Array(0.2300f, 0.3891f))
        ).toDF()

        val path = new File(folder, "model").getCanonicalPath

        withResource(hnsw.fit(items)) { model =>
          model.write.overwrite().save(path)
        }

        val newItems = Seq(
          InputRow(3000000, Array(0.4300f, 0.9891f))
        ).toDF()

        val other = hnsw
          .copy(ParamMap.empty)
          .setInitialModelPath(path)

        withResource(other.fit(newItems)) { model =>
          val query = InputRow(1000000, Array(0.0110f, 0.2341f))

          val queryItems = Seq(query).toDF()

          val result = model.transform(queryItems).as[OutputRow[Int, Array[Float], Float]].head()

          result.id should be(query.id)
          result.vector should be(query.vector)
          result.neighbors should be(
            Seq(Neighbor(1000000, 0.0f), Neighbor(3000000, 0.06521261f), Neighbor(2000000, 0.11621308f))
          )
        }
      }
    }

    "not duplicate items that are already in the initial model" in {
      val items          = (1 to 20).map(id => InputRow(id, Array(id.toFloat, 1f))).toDF()
      val reorderedItems = (20 to 1 by -1).map(id => InputRow(id, Array(id.toFloat, 1f))).toDF()

      withTempFolder { folder =>
        val path = new File(folder, "model").getCanonicalPath

        withResource(hnsw.fit(items)) { model =>
          model.write.overwrite().save(path)
        }

        withResource(hnsw.copy(ParamMap.empty).setInitialModelPath(path).fit(reorderedItems)) { model =>
          model.partitionSummaries().as[PartitionSummary].collect().map(_.size).sum should be(20)
        }
      }
    }

    "reject a refit with a partition column when the initial model was partitioned by identifier" in {
      val items = Seq(InputRow(1, Array(1f, 1f)), InputRow(2, Array(2f, 1f))).toDF()

      withTempFolder { folder =>
        val path = new File(folder, "model").getCanonicalPath

        withResource(hnsw.fit(items)) { model =>
          model.write.overwrite().save(path)
        }

        val newItems = Seq(PrePartitionedInputRow(0, 3, Array(3f, 1f))).toDF()
        val refit    = hnsw.copy(ParamMap.empty).setInitialModelPath(path).setPartitionCol("partition")

        the[IllegalArgumentException] thrownBy refit.fit(newItems) should have message
        "The initial model was partitioned by identifier, so partitionCol must not be set."
      }
    }

    "reject a refit without a partition column when the initial model was partitioned by column" in {
      val items = Seq(PrePartitionedInputRow(0, 1, Array(1f, 1f)), PrePartitionedInputRow(1, 2, Array(2f, 1f))).toDF()

      withTempFolder { folder =>
        val path = new File(folder, "model").getCanonicalPath

        withResource(hnsw.copy(ParamMap.empty).setPartitionCol("partition").fit(items)) { model =>
          model.write.overwrite().save(path)
        }

        val newItems = Seq(InputRow(3, Array(3f, 1f))).toDF()
        val refit    = hnsw.copy(ParamMap.empty).setInitialModelPath(path)

        the[IllegalArgumentException] thrownBy refit.fit(newItems) should have message
        "The initial model was partitioned by a partition column, so partitionCol must be set."
      }
    }

    "refit a model partitioned by column with a partition column" in {
      val items = Seq(PrePartitionedInputRow(0, 1, Array(1f, 1f)), PrePartitionedInputRow(1, 2, Array(2f, 1f))).toDF()

      withTempFolder { folder =>
        val path = new File(folder, "model").getCanonicalPath

        withResource(hnsw.copy(ParamMap.empty).setPartitionCol("partition").fit(items)) { model =>
          model.write.overwrite().save(path)
        }

        val reloadedPath = new File(folder, "reloaded").getCanonicalPath

        withResource(HnswSimilarityModel.load(path)) { model =>
          model.write.overwrite().save(reloadedPath)
        }

        an[IllegalArgumentException] should be thrownBy hnsw
          .copy(ParamMap.empty)
          .setInitialModelPath(reloadedPath)
          .fit(Seq(InputRow(3, Array(3f, 1f))).toDF())

        val newItems = Seq(PrePartitionedInputRow(1, 3, Array(3f, 1f))).toDF()
        val refit    = hnsw.copy(ParamMap.empty).setInitialModelPath(reloadedPath).setPartitionCol("partition")

        withResource(refit.fit(newItems)) { model =>
          model.partitionSummaries().as[PartitionSummary].collect().map(_.size).sorted should be(Array(1, 2))
        }
      }
    }

    "refit a model whose metadata does not record how it was partitioned" in {
      val items = Seq(InputRow(1, Array(1f, 1f)), InputRow(2, Array(2f, 1f))).toDF()

      withTempFolder { folder =>
        val path = new File(folder, "model").getCanonicalPath

        withResource(hnsw.fit(items)) { model =>
          model.write.overwrite().save(path)
        }

        val metadataFile = Paths.get(path, "metadata", "part-00000")
        val metadata     = new String(Files.readAllBytes(metadataFile), StandardCharsets.UTF_8)
        val legacy       = metadata.replace(",\"partitionedByColumn\":false", "")
        legacy should not be metadata
        Files.write(metadataFile, legacy.getBytes(StandardCharsets.UTF_8))
        Files.deleteIfExists(Paths.get(path, "metadata", ".part-00000.crc"))

        val newItems = Seq(PrePartitionedInputRow(0, 3, Array(3f, 1f))).toDF()
        val refit    = hnsw.copy(ParamMap.empty).setInitialModelPath(path).setPartitionCol("partition")

        withResource(refit.fit(newItems)) { model =>
          model.partitionSummaries().as[PartitionSummary].collect().map(_.size).sum should be(3)
        }
      }
    }

    "replace the vector of an item that is already in the initial model" in {
      withTempFolder { folder =>
        val path = new File(folder, "model").getCanonicalPath

        val items = Seq(InputRow(1, Array(1f, 0f)), InputRow(2, Array(0.7f, 0.7f))).toDF()
        withResource(hnsw.fit(items))(_.write.overwrite().save(path))

        val refit = hnsw.copy(ParamMap.empty).setInitialModelPath(path)
        withResource(refit.fit(Seq(InputRow(1, Array(0f, 1f))).toDF())) { model =>
          val query  = Seq(InputRow(9, Array(0f, 1f))).toDF()
          val result = model.transform(query).as[OutputRow[Int, Array[Float], Float]].head()

          result.neighbors.map(_.neighbor) should be(Seq(1, 2))
          result.neighbors.head.distance should be(0f +- 1e-6f)
        }
      }
    }

    "reject updating an item in an initial model that cannot update items" in {
      withTempFolder { folder =>
        val path       = new File(folder, "model").getCanonicalPath
        val similarity = hnsw.copy(ParamMap.empty).setNumPartitions(1)

        withResource(similarity.fit(Seq(InputRow(1, Array(1f, 0f))).toDF()))(_.write.overwrite().save(path))

        val legacyIndex = HnswIndex[Int, Array[Float], IntFloatArrayIndexItem, Float](
          dimensions = 2,
          distanceFunction = floatArrayDistanceFunction("cosine"),
          maxItemCount = 1,
          removeEnabled = false,
          itemIdSerializer = IntSerializer,
          itemSerializer = IntFloatArrayIndexItemSerializer
        )
        legacyIndex.add(IntFloatArrayIndexItem(1, Array(1f, 0f)))
        val out = Files.newOutputStream(Paths.get(path, "indices", "0"))
        try legacyIndex.save(out)
        finally out.close()
        Files.deleteIfExists(Paths.get(path, "indices", ".0.crc"))

        val refit = similarity.copy(ParamMap.empty).setInitialModelPath(path)

        val exception = intercept[Exception](refit.fit(Seq(InputRow(1, Array(0f, 1f))).toDF()))
        exception.getMessage should include("cannot update items")
      }
    }

    "reject a refit that sets a different m or distance function" in {
      withTempFolder { folder =>
        val path = new File(folder, "model").getCanonicalPath

        withResource(hnsw.fit(Seq(InputRow(1, Array(1f, 0f))).toDF()))(_.write.overwrite().save(path))

        val newItems = Seq(InputRow(2, Array(0f, 1f))).toDF()

        val differentM = intercept[Exception] {
          hnsw.copy(ParamMap.empty).setInitialModelPath(path).setM(32).fit(newItems)
        }
        differentM.getMessage should include("so m cannot be set to 32")

        val differentDistanceFunction = intercept[IllegalArgumentException] {
          hnsw.copy(ParamMap.empty).setInitialModelPath(path).setDistanceFunction("euclidean").fit(newItems)
        }
        differentDistanceFunction.getMessage should include("so distanceFunction cannot be set to euclidean")
      }
    }

    "reject a query with a different number of dimensions than the index" in {
      val items = Seq(InputRow(1, Array(1f, 0f, 0f)), InputRow(2, Array(0f, 1f, 0f))).toDF()

      withResource(hnsw.fit(items)) { model =>
        val query = Seq(InputRow(9, Array(1f, 0f))).toDF()

        val exception = intercept[Exception](model.transform(query).collect())
        exception.getMessage should include(
          "Query vector has 2 dimensions but the index holds vectors with 3 dimensions."
        )
      }
    }

    "fetch partition summaries" in {
      val items = Seq(
        InputRow(1000000L, Vectors.dense(0.0110, 0.2341)),
        InputRow(2000000L, Vectors.dense(0.2300, 0.3891)),
        InputRow(3000000L, Vectors.dense(0.4300, 0.9891))
      )

      withResource(hnsw.fit(items.toDF())) { model =>
        val summaries = model.partitionSummaries().as[PartitionSummary].collect()

        summaries should have size hnsw.getNumPartitions.toLong
        summaries.map(_.size).sum should be(items.size)
        all(summaries.map(_.ramBytesUsed)) should be > 0L
        summaries.map(_.numSearches).sum should be(0L)
      }
    }

    "count the searches each partition answered" in {
      val items = Seq(
        InputRow(1000000L, Vectors.dense(0.0110, 0.2341)),
        InputRow(2000000L, Vectors.dense(0.2300, 0.3891)),
        InputRow(3000000L, Vectors.dense(0.4300, 0.9891))
      )

      withResource(hnsw.fit(items.toDF())) { model =>
        model.transform(items.toDF()).collect()

        val summaries = model.partitionSummaries().as[PartitionSummary].collect()

        all(summaries.map(_.numSearches)) should be(items.size.toLong)
      }
    }

    "add up the searches of all replicas of a partition" in {
      val items = (1 to 20).map(id => InputRow(id.toLong, Vectors.dense(id.toDouble, 1.0)))

      withResource(hnsw.copy(ParamMap.empty).setNumPartitions(1).setNumReplicas(1).fit(items.toDF())) { model =>
        model.transform(spark.sparkContext.parallelize(items, 10).toDF()).collect()

        val summaries = model.partitionSummaries().as[PartitionSummary].collect()

        summaries.map(_.hosts.size).toSeq should be(Seq(2))
        summaries.map(_.numSearches).toSeq should be(Seq(items.size.toLong))
      }
    }
  }

}

case class PrePartitionedInputRow[TId, TVector](partition: Int, id: TId, vector: TVector)

case class QueryRow[TId, TVector](partitions: Seq[Int], id: TId, vector: TVector)

case class InputRow[TId, TVector](id: TId, vector: TVector)

case class Neighbor[TId, TDistance](neighbor: TId, distance: TDistance)

case class OutputRow[TId, TVector, TDistance](id: TId, vector: TVector, neighbors: Seq[Neighbor[TId, TDistance]])
