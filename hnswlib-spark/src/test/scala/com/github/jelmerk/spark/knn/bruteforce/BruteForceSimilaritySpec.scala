package com.github.jelmerk.spark.knn.bruteforce

import java.io.File

import com.github.jelmerk.TestHelpers._
import com.github.jelmerk.index.PartitionSummary
import com.github.jelmerk.spark.SharedSparkContext
import org.apache.spark.SparkConf
import org.apache.spark.ml.linalg.{DenseVector, SparseVector, Vectors}
import org.apache.spark.ml.param.ParamMap
import org.scalatest.matchers.should.Matchers._
import org.scalatest.wordspec.AnyWordSpec

class BruteForceSimilaritySpec extends AnyWordSpec with SharedSparkContext {

  import spark.implicits._

  override def conf: SparkConf = super.conf
    .set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
    .set("spark.kryo.registrator", "com.github.jelmerk.spark.HnswLibKryoRegistrator")
    .set("spark.speculation", "false")
    .set("spark.ui.enabled", "true")

  private val bruteforce = new BruteForceSimilarity()
    .setIdentifierCol("id")
    .setFeaturesCol("vector")
    .setNumPartitions(2)
    .setNumReplicas(0)
    .setNumThreads(1)
    .setK(10)
    .setPredictionCol("neighbors")

  "BruteForceSimilarity" should {

    "query pre-partitioned data" in {

      val similarity = bruteforce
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

    "return the k nearest neighbors across partitions" in {

      val similarity = bruteforce
        .copy(ParamMap.empty)
        .setPartitionCol("partition")
        .setDistanceFunction("euclidean")
        .setK(3)

      val indexItems = (0 until 6)
        .map { i =>
          PrePartitionedInputRow(partition = i % 2, id = i, vector = Vectors.dense(i.toDouble, 0.0))
        }
        .toDF()

      withResource(similarity.fit(indexItems)) { model =>
        val queries = Seq(InputRow(id = 100, vector = Vectors.dense(0.0, 0.0))).toDF()

        val result = model
          .transform(queries)
          .as[OutputRow[Int, DenseVector, Double]]
          .head()

        result.neighbors.map(_.neighbor) should be(Seq(0, 1, 2))
      }
    }

    "give the model the uid of the estimator" in {
      val items = Seq(InputRow(1000000L, Vectors.dense(0.0110, 0.2341))).toDF()

      withResource(bruteforce.fit(items)) { model =>
        model.uid should be(bruteforce.uid)
      }
    }

    "reject partitions that are out of range" in {
      val similarity = bruteforce
        .copy(ParamMap.empty)
        .setPartitionCol("partition")

      val indexItems =
        Seq(PrePartitionedInputRow(partition = 2, id = 1000000, vector = Vectors.dense(0.0110, 0.2341))).toDF()

      val exception = the[Exception] thrownBy similarity.fit(indexItems)

      Iterator
        .iterate[Throwable](exception)(_.getCause)
        .takeWhile(_ != null)
        .map(_.getMessage)
        .mkString should include("Partition 2 is out of range, it must be between 0 and 1.")
    }

    "reject queries with a different vector type than the index" in {
      val items = Seq(InputRow(1000000, Array(0.0110f, 0.2341f))).toDF()

      withResource(bruteforce.fit(items)) { model =>
        val queries = Seq(InputRow(1000000, Array(0.0110, 0.2341))).toDF()

        the[IllegalArgumentException] thrownBy model.transform(queries) should have message
        "Column vector is of type double_array but the index holds vectors of type float_array."
      }
    }

    "query partitions that are listed more than once" in {

      val similarity = bruteforce
        .copy(ParamMap.empty)
        .setPartitionCol("partition")
        .setQueryPartitionsCol("partitions")

      val indexItems = Seq(
        PrePartitionedInputRow(partition = 0, id = 1000000, vector = Vectors.dense(0.0110, 0.2341)),
        PrePartitionedInputRow(partition = 0, id = 2000000, vector = Vectors.dense(0.2300, 0.3891)),
        PrePartitionedInputRow(partition = 1, id = 3000000, vector = Vectors.dense(0.4300, 0.9891))
      ).toDF()

      withResource(similarity.fit(indexItems)) { model =>
        val queries = Seq(
          QueryRow(partitions = Seq(0, 0), id = 1000000, vector = Vectors.dense(0.0110, 0.2341)),
          QueryRow(partitions = Seq(0), id = 2000000, vector = Vectors.dense(0.2300, 0.3891))
        ).toDF().coalesce(1)

        val results = model
          .transform(queries)
          .as[OutputRow[Int, DenseVector, Double]]
          .collect()
          .map(row => row.id -> row.neighbors.map(_.neighbor))
          .toMap

        results should be(Map(1000000 -> Seq(1000000, 2000000), 2000000 -> Seq(2000000, 1000000)))
      }
    }

    "index and query dense vectors" in {

      val items = Seq(
        InputRow(1000000L, Vectors.dense(0.0110, 0.2341)),
        InputRow(2000000L, Vectors.dense(0.2300, 0.3891)),
        InputRow(3000000L, Vectors.dense(0.4300, 0.9891))
      ).toDF()

      withResource(bruteforce.fit(items)) { model =>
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

      withResource(bruteforce.fit(items)) { model =>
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

      withResource(bruteforce.fit(items)) { model =>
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

      withResource(bruteforce.fit(items)) { model =>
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

    "save and load bruteforce" in {
      withTempFolder { folder =>
        val path = new File(folder, "hnsw")
        bruteforce.write.overwrite().save(path.toString)

        val loadedBruteforce = BruteForceSimilarity.read.load(path.toString)

        loadedBruteforce.getIdentifierCol should be(bruteforce.getIdentifierCol)
        loadedBruteforce.getFeaturesCol should be(bruteforce.getFeaturesCol)
      }
    }

    "save and load bruteforce model" in {
      withTempFolder { folder =>
        val items = Seq(
          InputRow(1000000, Array(0.0110f, 0.2341f)),
          InputRow(2000000, Array(0.2300f, 0.3891f)),
          InputRow(3000000, Array(0.4300f, 0.9891f))
        ).toDF()

        val path = new File(folder, "model").getCanonicalPath

        withResource(bruteforce.fit(items)) { model =>
          model.write.overwrite().save(path)
        }

        withResource(BruteForceSimilarityModel.load(path)) { model =>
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

        withResource(bruteforce.fit(items)) { model =>
          model.write.overwrite().save(path)
        }

        val newItems = Seq(
          InputRow(3000000, Array(0.4300f, 0.9891f))
        ).toDF()

        val other = bruteforce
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

    "fetch partition summaries" in {
      val items = Seq(
        InputRow(1000000L, Vectors.dense(0.0110, 0.2341)),
        InputRow(2000000L, Vectors.dense(0.2300, 0.3891)),
        InputRow(3000000L, Vectors.dense(0.4300, 0.9891))
      )

      withResource(bruteforce.fit(items.toDF())) { model =>
        val summaries = model.partitionSummaries().as[PartitionSummary].collect()

        summaries should have size bruteforce.getNumPartitions.toLong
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

      withResource(bruteforce.fit(items.toDF())) { model =>
        model.transform(items.toDF()).collect()

        val summaries = model.partitionSummaries().as[PartitionSummary].collect()

        all(summaries.map(_.numSearches)) should be(items.size.toLong)
      }
    }

    "add up the searches of all replicas of a partition" in {
      val items = (1 to 20).map(id => InputRow(id.toLong, Vectors.dense(id.toDouble, 1.0)))

      withResource(bruteforce.copy(ParamMap.empty).setNumPartitions(1).setNumReplicas(1).fit(items.toDF())) { model =>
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
