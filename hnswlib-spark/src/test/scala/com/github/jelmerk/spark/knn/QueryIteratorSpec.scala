package com.github.jelmerk.spark.knn

import java.net.InetSocketAddress

import scala.collection.Seq

import com.github.jelmerk.auth.{BearerToken, TransportSecurity}
import com.github.jelmerk.index.{IndexClient, IndexClientFactory, ResultMapper, SimilarityResultMapper}
import com.github.jelmerk.registration.PartitionAndReplica
import org.apache.spark.sql.Row
import org.scalatest.matchers.should.Matchers._
import org.scalatest.wordspec.AnyWordSpec

class QueryIteratorSpec extends AnyWordSpec {

  private class CountingClient
      extends IndexClient[Int, Array[Float], Float](
        Map.empty,
        null,
        null,
        null,
        TransportSecurity(BearerToken("token"), None)
      ) {
    var searches  = 0
    var shutdowns = 0

    override def search(
        vectorColumn: String,
        queryPartitionsColumn: Option[String],
        queryIdentifierColumn: Option[String],
        batch: Seq[Row],
        k: Int,
        resultMapper: ResultMapper[Int, Float]
    ): Iterator[Row] = {
      searches += 1
      batch.iterator
    }

    override def shutdown(): Unit = shutdowns += 1
  }

  private class CountingClientFactory(client: CountingClient)
      extends IndexClientFactory[Int, Array[Float], Float](null, null, null) {
    var created = 0

    override def create(
        servers: Map[PartitionAndReplica, InetSocketAddress],
        security: TransportSecurity
    ): IndexClient[Int, Array[Float], Float] = {
      created += 1
      client
    }
  }

  "QueryIterator" should {

    "only search a batch when it is consumed" in {
      val client  = new CountingClient
      val records = Iterator.range(0, 2500).map(i => Row(i))

      val iterator =
        new QueryIterator(
          Map.empty,
          new CountingClientFactory(client),
          TransportSecurity(BearerToken("token"), None),
          records,
          1000,
          5,
          "vector",
          None,
          None,
          new SimilarityResultMapper[Int, Float]
        )

      iterator.next()
      client.searches should be(1)

      iterator.map(_.getInt(0)).toList should be((1 until 2500).toList)
      client.searches should be(3)
    }

    "not create a client when there are no records" in {
      val factory = new CountingClientFactory(new CountingClient)

      val iterator =
        new QueryIterator(
          Map.empty,
          factory,
          TransportSecurity(BearerToken("token"), None),
          Iterator.empty,
          1000,
          5,
          "vector",
          None,
          None,
          new SimilarityResultMapper[Int, Float]
        )

      iterator.hasNext should be(false)
      factory.created should be(0)
    }

    "shut down the client when closed before all records are consumed" in {
      val client  = new CountingClient
      val records = Iterator.range(0, 2500).map(i => Row(i))

      val iterator =
        new QueryIterator(
          Map.empty,
          new CountingClientFactory(client),
          TransportSecurity(BearerToken("token"), None),
          records,
          1000,
          5,
          "vector",
          None,
          None,
          new SimilarityResultMapper[Int, Float]
        )

      iterator.next()
      client.shutdowns should be(0)

      iterator.close()
      client.shutdowns should be(1)
    }

    "stop searching once closed" in {
      val client  = new CountingClient
      val records = Iterator.range(0, 2500).map(i => Row(i))

      val iterator =
        new QueryIterator(
          Map.empty,
          new CountingClientFactory(client),
          TransportSecurity(BearerToken("token"), None),
          records,
          1000,
          5,
          "vector",
          None,
          None,
          new SimilarityResultMapper[Int, Float]
        )

      iterator.next()
      iterator.close()

      iterator.hasNext should be(false)
      an[IllegalStateException] should be thrownBy iterator.next()
      client.searches should be(1)
    }

    "stop searching after a search fails" in {
      val client = new CountingClient {
        override def search(
            vectorColumn: String,
            queryPartitionsColumn: Option[String],
            queryIdentifierColumn: Option[String],
            batch: Seq[Row],
            k: Int,
            resultMapper: ResultMapper[Int, Float]
        ): Iterator[Row] = {
          searches += 1
          throw new IllegalArgumentException("search failed")
        }
      }
      val records = Iterator.range(0, 2500).map(i => Row(i))

      val iterator =
        new QueryIterator(
          Map.empty,
          new CountingClientFactory(client),
          TransportSecurity(BearerToken("token"), None),
          records,
          1000,
          5,
          "vector",
          None,
          None,
          new SimilarityResultMapper[Int, Float]
        )

      an[IllegalArgumentException] should be thrownBy iterator.next()

      iterator.hasNext should be(false)
      client.searches should be(1)
      client.shutdowns should be(1)
    }
  }
}
