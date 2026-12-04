package com.github.jelmerk.index

import java.net.InetSocketAddress

import scala.concurrent.{ExecutionContext, Future}

import com.github.jelmerk.index.IndexServiceGrpc.IndexService
import com.github.jelmerk.registration.PartitionAndReplica
import com.github.jelmerk.spark.knn.Codec
import io.grpc.netty.NettyServerBuilder
import io.grpc.stub.StreamObserver
import org.apache.spark.sql.Row
import org.scalatest.concurrent.{Signaler, ThreadSignaler, TimeLimits}
import org.scalatest.matchers.should.Matchers._
import org.scalatest.time.SpanSugar._
import org.scalatest.wordspec.AnyWordSpec

class IndexClientSpec extends AnyWordSpec with TimeLimits {

  implicit val signaler: Signaler = ThreadSignaler

  private object IdCodec extends Codec[Int, Id] {
    override def encode(a: Int): Id = Id(Id.Value.IntId(a))
    override def decode(b: Id): Int = b.getIntId
  }

  private object DistanceCodec extends Codec[Float, Distance] {
    override def encode(a: Float): Distance = Distance(Distance.Value.FloatDistance(a))
    override def decode(b: Distance): Float = b.getFloatDistance
  }

  private object CompletingIndexService extends IndexService {
    override def search(responseObserver: StreamObserver[SearchResponse]): StreamObserver[SearchRequest] =
      new StreamObserver[SearchRequest] {
        override def onNext(value: SearchRequest): Unit = responseObserver.onCompleted()
        override def onError(t: Throwable): Unit        = ()
        override def onCompleted(): Unit                = ()
      }

    override def saveIndex(request: SaveIndexRequest): Future[SaveIndexResponse] = Future.never
    override def summary(request: SummaryRequest): Future[SummaryResponse]       = Future.never
  }

  "IndexClient" should {

    "fail when a search stream completes before all results are received" in {
      val server = NettyServerBuilder
        .forAddress(new InetSocketAddress("localhost", 0))
        .addService(IndexServiceGrpc.bindService(CompletingIndexService, ExecutionContext.global))
        .build()
        .start()

      try {
        val address = new InetSocketAddress("localhost", server.getPort)
        val vector  = Vector(Vector.Value.FloatArrayVector(FloatArrayVector(Array(1f))))
        val client  = new IndexClient[Int, Array[Float], Float](
          Map(PartitionAndReplica(0, 0) -> address),
          (_, _) => vector,
          IdCodec,
          DistanceCodec
        )

        try {
          val results = client.search("vector", None, Seq(Row(1)), 1)

          failAfter(30.seconds) {
            an[IllegalStateException] should be thrownBy results.next()
          }
        } finally {
          client.shutdown()
        }
      } finally {
        server.shutdownNow()
      }
    }
  }
}
