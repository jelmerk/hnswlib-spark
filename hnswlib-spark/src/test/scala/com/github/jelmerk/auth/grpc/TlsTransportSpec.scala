package com.github.jelmerk.auth.grpc

import java.net.InetSocketAddress
import java.util.concurrent.TimeUnit

import scala.concurrent.{Await, ExecutionContext, Future}
import scala.concurrent.duration._

import com.github.jelmerk.auth.TlsCertificate
import com.github.jelmerk.index._
import com.github.jelmerk.index.IndexServiceGrpc.IndexService
import io.grpc.{ManagedChannel, Status, StatusRuntimeException}
import io.grpc.netty.{NettyChannelBuilder, NettyServerBuilder}
import io.grpc.stub.StreamObserver
import org.scalatest.matchers.should.Matchers._
import org.scalatest.wordspec.AnyWordSpec

class TlsTransportSpec extends AnyWordSpec {

  private object SummaryIndexService extends IndexService {
    override def search(responseObserver: StreamObserver[SearchResponse]): StreamObserver[SearchRequest] =
      throw new UnsupportedOperationException
    override def saveIndex(request: SaveIndexRequest): Future[SaveIndexResponse] = Future.never
    override def summary(request: SummaryRequest): Future[SummaryResponse]       = Future.successful(SummaryResponse(3))
  }

  private val certificate = TlsCertificate.generate()

  private def withServer[T](fn: Int => T): T = {
    val server = TlsTransport
      .configureServer(NettyServerBuilder.forAddress(new InetSocketAddress("localhost", 0)), Some(certificate))
      .addService(IndexServiceGrpc.bindService(SummaryIndexService, ExecutionContext.global))
      .build()
      .start()
    try fn(server.getPort)
    finally server.shutdownNow().awaitTermination(10, TimeUnit.SECONDS)
  }

  private def summary(port: Int, tls: Option[TlsCertificate]): Int = {
    val channel: ManagedChannel =
      TlsTransport.configureChannel(NettyChannelBuilder.forAddress("localhost", port), tls).build()
    try Await.result(IndexServiceGrpc.stub(channel).summary(SummaryRequest()), 30.seconds).size
    finally channel.shutdownNow()
  }

  "TlsTransport" should {

    "accept clients that trust the server certificate" in {
      withServer(port => summary(port, Some(certificate)) should be(3))
    }

    "reject plaintext clients" in {
      withServer { port =>
        intercept[StatusRuntimeException](summary(port, None)).getStatus.getCode should be(Status.Code.UNAVAILABLE)
      }
    }

    "reject clients that trust a different certificate" in {
      withServer { port =>
        intercept[StatusRuntimeException](summary(port, Some(TlsCertificate.generate()))).getStatus.getCode should be(
          Status.Code.UNAVAILABLE
        )
      }
    }
  }

  "TlsCertificate" should {

    "generate a PEM encoded certificate and PKCS #8 private key" in {
      certificate.certificatePem should startWith("-----BEGIN CERTIFICATE-----\n")
      certificate.privateKeyPem should startWith("-----BEGIN PRIVATE KEY-----\n")
    }

    "not reveal its private key when printed" in {
      certificate.toString should not include "PRIVATE KEY"
    }
  }
}
