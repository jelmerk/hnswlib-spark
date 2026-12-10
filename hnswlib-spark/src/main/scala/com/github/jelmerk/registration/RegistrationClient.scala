package com.github.jelmerk.registration

import java.net.{InetSocketAddress, SocketAddress}
import java.util.concurrent.TimeUnit

import scala.concurrent.Await
import scala.concurrent.duration.Duration

import com.github.jelmerk.auth.BearerToken
import com.github.jelmerk.auth.grpc.BearerTokenAuth
import io.grpc.netty.NettyChannelBuilder

object RegistrationClient {

  def register(
      server: SocketAddress,
      partitionNo: Int,
      replicaNo: Int,
      indexServerAddress: InetSocketAddress,
      token: BearerToken
  ): RegisterResponse = {
    val channel = NettyChannelBuilder
      .forAddress(server)
      .usePlaintext
      .build()

    try {
      val client = RegistrationServiceGrpc
        .stub(channel)
        .withDeadlineAfter(1, TimeUnit.MINUTES)
        .withCallCredentials(BearerTokenAuth.credentials(token))

      val request = RegisterRequest(
        partitionNum = partitionNo,
        replicaNum = replicaNo,
        indexServerAddress.getHostName,
        indexServerAddress.getPort
      )

      val response = client.register(request)

      Await.result(response, Duration.Inf)
    } finally {
      channel.shutdownNow()
    }

  }
}
