package com.github.jelmerk.index

import java.io.{InputStream, OutputStream}
import java.net.{InetAddress, InetSocketAddress, ServerSocket, Socket}
import java.util.concurrent.ConcurrentLinkedQueue

import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._
import scala.util.Try

import com.github.jelmerk.auth.{BearerToken, TransportSecurity}
import com.github.jelmerk.index.IndexServiceGrpc.IndexService
import com.github.jelmerk.registration.PartitionAndReplica
import com.github.jelmerk.spark.knn.Codec
import io.grpc.netty.NettyServerBuilder
import io.grpc.stub.StreamObserver
import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.expressions.GenericRowWithSchema
import org.apache.spark.sql.types.{ArrayType, IntegerType, StructType}
import org.scalatest.concurrent.{Signaler, ThreadSignaler, TimeLimits}
import org.scalatest.matchers.should.Matchers._
import org.scalatest.time.{Seconds, Span}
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

  private object SilentIndexService extends IndexService {
    override def search(responseObserver: StreamObserver[SearchResponse]): StreamObserver[SearchRequest] =
      new StreamObserver[SearchRequest] {
        override def onNext(value: SearchRequest): Unit = ()
        override def onError(t: Throwable): Unit        = ()
        override def onCompleted(): Unit                = ()
      }

    override def saveIndex(request: SaveIndexRequest): Future[SaveIndexResponse] = Future.never
    override def summary(request: SummaryRequest): Future[SummaryResponse]       = Future.successful(SummaryResponse(0))
  }

  private class BlackholeProxy(target: InetSocketAddress) {
    @volatile var blackholed = false

    private val serverSocket = new ServerSocket(0, 50, InetAddress.getLoopbackAddress)
    private val sockets      = new ConcurrentLinkedQueue[Socket]()

    val address = new InetSocketAddress(InetAddress.getLoopbackAddress, serverSocket.getLocalPort)

    daemon {
      while (!serverSocket.isClosed) {
        Try(serverSocket.accept()).foreach { client =>
          val upstream = new Socket(target.getAddress, target.getPort)
          sockets.add(client)
          sockets.add(upstream)
          daemon(pump(client.getInputStream, upstream.getOutputStream))
          daemon(pump(upstream.getInputStream, client.getOutputStream))
        }
      }
    }

    def close(): Unit = {
      Try(serverSocket.close())
      sockets.asScala.foreach(socket => Try(socket.close()))
    }

    private def pump(in: InputStream, out: OutputStream): Unit = Try {
      val buffer = new Array[Byte](8192)
      var read   = in.read(buffer)
      while (read >= 0) {
        if (!blackholed) {
          out.write(buffer, 0, read)
          out.flush()
        }
        read = in.read(buffer)
      }
    }

    private def daemon(body: => Unit): Unit = {
      val thread = new Thread(() => body)
      thread.setDaemon(true)
      thread.start()
    }
  }

  private def unconnectedClient(): IndexClient[Int, Array[Float], Float] = {
    val address = new InetSocketAddress(InetAddress.getLoopbackAddress, 1)
    val vector  = Vector(Vector.Value.FloatArrayVector(FloatArrayVector(Array(1f))))
    new IndexClient[Int, Array[Float], Float](
      Map(PartitionAndReplica(0, 0) -> address, PartitionAndReplica(1, 0) -> address),
      (_, _) => vector,
      IdCodec,
      DistanceCodec,
      TransportSecurity(BearerToken("token"), None)
    )
  }

  private def queryRow(partitions: Seq[Int]): Row = new GenericRowWithSchema(
    Array(partitions),
    new StructType().add("partitions", ArrayType(IntegerType))
  )

  private def neighbors(results: (Int, Float)*): Seq[Neighbor[Int, Float]] =
    results.map { case (id, distance) => Neighbor(id, distance, 0.0, 1.0) }

  "IndexClient.topK" should {

    "return the k closest results ordered by distance" in {
      IndexClient.topK(neighbors(1 -> 0.3f, 2 -> 0.1f, 3 -> 0.2f), 2) should be(neighbors(2 -> 0.1f, 3 -> 0.2f))
    }

    "return an identifier found in multiple partitions once with its smallest distance" in {
      IndexClient.topK(neighbors(1 -> 0.3f, 2 -> 0.2f, 1 -> 0.1f, 2 -> 0.4f, 3 -> 0.5f), 2) should be(
        neighbors(1 -> 0.1f, 2 -> 0.2f)
      )
    }
  }

  "IndexClient" should {

    "fail when the connection to an index server stops responding" in {
      val server = NettyServerBuilder
        .forAddress(new InetSocketAddress("localhost", 0))
        .addService(IndexServiceGrpc.bindService(SilentIndexService, ExecutionContext.global))
        .build()
        .start()

      val proxy = new BlackholeProxy(new InetSocketAddress(InetAddress.getLoopbackAddress, server.getPort))

      try {
        val vector = Vector(Vector.Value.FloatArrayVector(FloatArrayVector(Array(1f))))
        val client = new IndexClient[Int, Array[Float], Float](
          Map(PartitionAndReplica(0, 0) -> proxy.address),
          (_, _) => vector,
          IdCodec,
          DistanceCodec,
          TransportSecurity(BearerToken("token"), None),
          keepAliveTime = 10.seconds,
          keepAliveTimeout = 1.second
        )

        try {
          client.partitionSummaries()
          proxy.blackholed = true

          val results = client.search("vector", None, None, Seq(Row(1)), 1, new SimilarityResultMapper[Int, Float])

          failAfter(Span(30, Seconds)) {
            an[Exception] should be thrownBy results.next()
          }
        } finally {
          client.shutdown()
        }
      } finally {
        proxy.close()
        server.shutdownNow()
      }
    }

    "reject a null query partitions value" in {
      val client = unconnectedClient()

      try {
        val exception = intercept[IllegalArgumentException] {
          client.search(
            "vector",
            Some("partitions"),
            None,
            Seq(queryRow(null)),
            1,
            new SimilarityResultMapper[Int, Float]
          )
        }
        exception.getMessage should be("Query partitions column partitions is null.")
      } finally {
        client.shutdown()
      }
    }

    "reject a query partition that is out of range" in {
      val client = unconnectedClient()

      try {
        val exception = intercept[IllegalArgumentException] {
          client.search(
            "vector",
            Some("partitions"),
            None,
            Seq(queryRow(Seq(0, 2))),
            1,
            new SimilarityResultMapper[Int, Float]
          )
        }
        exception.getMessage should be(
          "Query partition 2 in column partitions is out of range, it must be between 0 and 1."
        )
      } finally {
        client.shutdown()
      }
    }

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
          DistanceCodec,
          TransportSecurity(BearerToken("token"), None)
        )

        try {
          val results = client.search("vector", None, None, Seq(Row(1)), 1, new SimilarityResultMapper[Int, Float])

          failAfter(Span(30, Seconds)) {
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
