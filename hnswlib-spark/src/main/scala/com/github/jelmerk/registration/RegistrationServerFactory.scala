package com.github.jelmerk.registration

import java.net.InetSocketAddress
import java.util.concurrent.{ConcurrentHashMap, Executors, TimeUnit}

import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.jdk.CollectionConverters._
import scala.util.Try

import com.github.jelmerk.auth.TransportSecurity
import com.github.jelmerk.auth.grpc.{BearerTokenAuth, TlsTransport}
import com.github.jelmerk.registration.RegistrationServiceGrpc.RegistrationService
import io.grpc.ServerInterceptors
import io.grpc.netty.NettyServerBuilder

class DefaultRegistrationService(expectedRegistrations: Int) extends RegistrationService {

  private val registrations = new ConcurrentHashMap[PartitionAndReplica, InetSocketAddress]()

  private val completed = Promise[Map[PartitionAndReplica, InetSocketAddress]]()

  private[registration] def allRegistrations: Future[Map[PartitionAndReplica, InetSocketAddress]] = completed.future

  override def register(request: RegisterRequest): Future[RegisterResponse] = {

    val key           = PartitionAndReplica(request.partitionNum, request.replicaNum)
    val previousValue = Option(registrations.put(key, new InetSocketAddress(request.host, request.port)))

    if (previousValue.isEmpty && registrations.size == expectedRegistrations) {
      completed.trySuccess(registrations.asScala.toMap)
    }

    Future.successful(RegisterResponse())
  }

}

final case class PartitionAndReplica(partitionNum: Int, replicaNum: Int)

class RegistrationServer(host: String, numPartitions: Int, numReplicas: Int, security: TransportSecurity) {

  private val executor = Executors.newSingleThreadExecutor()

  private val executionContext: ExecutionContext = ExecutionContext.fromExecutor(executor)

  private val service = new DefaultRegistrationService(numPartitions + (numReplicas * numPartitions))

  private val server = TlsTransport
    .configureServer(NettyServerBuilder.forAddress(new InetSocketAddress(host, 0)), security.tls)
    .addService(
      ServerInterceptors.intercept(
        RegistrationServiceGrpc.bindService(service, executionContext),
        BearerTokenAuth.interceptor(security.token)
      )
    )
    .build()

  def start(): InetSocketAddress = {
    server.start()
    server.getListenSockets.asScala.headOption
      .collect { case addr: InetSocketAddress =>
        addr
      }
      .getOrElse(throw new IllegalStateException)
  }

  def registrations: Future[Map[PartitionAndReplica, InetSocketAddress]] = service.allRegistrations

  def shutdown(): Unit = {
    Try(server.shutdown())
    Try(server.awaitTermination(30, TimeUnit.SECONDS))
    Try(executor.shutdown())
  }

}

object RegistrationServerFactory {

  def create(host: String, numPartitions: Int, numReplicas: Int, security: TransportSecurity): RegistrationServer =
    new RegistrationServer(host, numPartitions, numReplicas, security)
}
