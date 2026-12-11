package com.github.jelmerk.spark.knn.hnsw

import java.io.File

import scala.concurrent.Await
import scala.concurrent.duration._

import com.github.jelmerk.TestHelpers._
import com.github.jelmerk.index.{IndexServiceGrpc, PartitionSummary, SummaryRequest}
import com.github.jelmerk.spark.SharedSparkContext
import io.grpc.StatusRuntimeException
import io.grpc.netty.NettyChannelBuilder
import org.apache.spark.SparkConf
import org.scalatest.matchers.should.Matchers._
import org.scalatest.wordspec.AnyWordSpec

class HnswSimilarityTlsSpec extends AnyWordSpec with SharedSparkContext {

  import spark.implicits._

  override def conf: SparkConf = super.conf.set("spark.hnswlib.grpc.tls", "true")

  private val hnsw = new HnswSimilarity()
    .setIdentifierCol("id")
    .setFeaturesCol("vector")
    .setNumPartitions(2)
    .setNumThreads(1)
    .setK(2)
    .setPredictionCol("neighbors")

  private lazy val items = Seq(
    InputRow(1, Array(1f, 0f)),
    InputRow(2, Array(0.7f, 0.7f)),
    InputRow(3, Array(0f, 1f))
  ).toDF()

  "HnswSimilarity with TLS" should {

    "index, query, save and load" in {
      withTempFolder { folder =>
        val path = new File(folder, "model").getCanonicalPath

        withDisposableResource(hnsw.fit(items)) { model =>
          model.transform(items).as[OutputRow[Int, Array[Float], Float]].collect().map(_.neighbors.size) should be(
            Array(2, 2, 2)
          )
          model.partitionSummaries().as[PartitionSummary].collect().map(_.size).sum should be(3)
          model.write.overwrite().save(path)
        }

        withDisposableResource(HnswSimilarityModel.load(path)) { model =>
          model.transform(items).count() should be(3)
        }
      }
    }

    "refuse plaintext connections to the index servers" in {
      withDisposableResource(hnsw.fit(items)) { model =>
        val address = model.asInstanceOf[HnswSimilarityModelImpl[_, _, _, _]].indexAddresses.values.head
        val channel = NettyChannelBuilder.forAddress(address).usePlaintext().build()
        try {
          an[StatusRuntimeException] should be thrownBy Await.result(
            IndexServiceGrpc.stub(channel).summary(SummaryRequest()),
            30.seconds
          )
        } finally channel.shutdownNow()
      }
    }
  }
}
