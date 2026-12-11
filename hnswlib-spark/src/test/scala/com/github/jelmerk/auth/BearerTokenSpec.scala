package com.github.jelmerk.auth

import java.net.InetSocketAddress
import java.util.concurrent.TimeUnit

import scala.concurrent.{Await, ExecutionContext, Future}
import scala.concurrent.duration._

import com.github.jelmerk.auth.grpc.BearerTokenAuth
import com.github.jelmerk.index._
import com.github.jelmerk.index.IndexServiceGrpc.IndexService
import com.github.jelmerk.registration.{RegistrationClient, RegistrationServerFactory}
import io.grpc.{ManagedChannel, ServerInterceptors, Status, StatusRuntimeException}
import io.grpc.netty.{NettyChannelBuilder, NettyServerBuilder}
import io.grpc.stub.StreamObserver
import org.scalatest.matchers.should.Matchers._
import org.scalatest.wordspec.AnyWordSpec

class BearerTokenSpec extends AnyWordSpec {

  private object SummaryIndexService extends IndexService {
    override def search(responseObserver: StreamObserver[SearchResponse]): StreamObserver[SearchRequest] =
      throw new UnsupportedOperationException
    override def saveIndex(request: SaveIndexRequest): Future[SaveIndexResponse] = Future.never
    override def summary(request: SummaryRequest): Future[SummaryResponse]       = Future.successful(SummaryResponse(3))
  }

  private def withIndexServer[T](token: BearerToken)(fn: ManagedChannel => T): T = {
    val server = NettyServerBuilder
      .forAddress(new InetSocketAddress("localhost", 0))
      .addService(
        ServerInterceptors.intercept(
          IndexServiceGrpc.bindService(SummaryIndexService, ExecutionContext.global),
          BearerTokenAuth.interceptor(token)
        )
      )
      .build()
      .start()
    val channel = NettyChannelBuilder.forAddress("localhost", server.getPort).usePlaintext().build()
    try fn(channel)
    finally {
      channel.shutdownNow()
      server.shutdownNow().awaitTermination(10, TimeUnit.SECONDS)
    }
  }

  private def status(call: => Future[_]): Status.Code =
    intercept[StatusRuntimeException](Await.result(call, 30.seconds)).getStatus.getCode

  "BearerToken" should {

    "generate different tokens" in {
      BearerToken.generate() should not be BearerToken.generate()
    }

    "not reveal its value when printed" in {
      BearerToken("secret").toString should not include "secret"
    }

    "reject calls without a token" in {
      withIndexServer(BearerToken("secret")) { channel =>
        status(IndexServiceGrpc.stub(channel).summary(SummaryRequest())) should be(Status.Code.UNAUTHENTICATED)
      }
    }

    "reject calls with a different token" in {
      withIndexServer(BearerToken("secret")) { channel =>
        val stub = IndexServiceGrpc.stub(channel).withCallCredentials(BearerTokenAuth.credentials(BearerToken("other")))
        status(stub.summary(SummaryRequest())) should be(Status.Code.UNAUTHENTICATED)
      }
    }

    "accept calls with the token" in {
      withIndexServer(BearerToken("secret")) { channel =>
        val stub =
          IndexServiceGrpc.stub(channel).withCallCredentials(BearerTokenAuth.credentials(BearerToken("secret")))
        Await.result(stub.summary(SummaryRequest()), 30.seconds).size should be(3)
      }
    }

    "only accept registrations with the token" in {
      val server  = RegistrationServerFactory.create("localhost", 1, 0, TransportSecurity(BearerToken("secret"), None))
      val address = server.start()
      try {
        val indexServer = new InetSocketAddress("localhost", 1234)

        val rejected = intercept[StatusRuntimeException] {
          RegistrationClient.register(address, 0, 0, indexServer, TransportSecurity(BearerToken("other"), None))
        }
        rejected.getStatus.getCode should be(Status.Code.UNAUTHENTICATED)

        RegistrationClient.register(address, 0, 0, indexServer, TransportSecurity(BearerToken("secret"), None))
        Await.result(server.registrations, 30.seconds).keySet.map(_.partitionNum) should be(Set(0))
      } finally {
        server.shutdown()
      }
    }
  }
}
