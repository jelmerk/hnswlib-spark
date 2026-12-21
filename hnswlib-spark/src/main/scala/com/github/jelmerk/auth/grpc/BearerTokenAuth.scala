package com.github.jelmerk.auth.grpc

import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest
import java.util.concurrent.Executor

import com.github.jelmerk.auth.BearerToken
import io.grpc.{CallCredentials, Metadata, ServerCall, ServerCallHandler, ServerInterceptor, Status}

/** Sends and checks bearer tokens as the authorization header of gRPC calls. */
private[jelmerk] object BearerTokenAuth {

  private[grpc] val authorizationKey = Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER)

  /** Call credentials that send the token with every call. */
  def credentials(token: BearerToken): CallCredentials = new BearerTokenCredentials(token)

  /** Server interceptor that rejects calls that do not carry the token. */
  def interceptor(token: BearerToken): ServerInterceptor = new BearerTokenInterceptor(token)

  private[grpc] def headerValue(token: BearerToken): String = s"Bearer ${token.value}"
}

private final class BearerTokenCredentials(token: BearerToken) extends CallCredentials {

  override def applyRequestMetadata(
      requestInfo: CallCredentials.RequestInfo,
      appExecutor: Executor,
      applier: CallCredentials.MetadataApplier
  ): Unit = {
    val headers = new Metadata()
    headers.put(BearerTokenAuth.authorizationKey, BearerTokenAuth.headerValue(token))
    applier.apply(headers)
  }

  override def thisUsesUnstableApi(): Unit = ()
}

private final class BearerTokenInterceptor(token: BearerToken) extends ServerInterceptor {

  private val expected = BearerTokenAuth.headerValue(token).getBytes(UTF_8)

  override def interceptCall[ReqT, RespT](
      call: ServerCall[ReqT, RespT],
      headers: Metadata,
      next: ServerCallHandler[ReqT, RespT]
  ): ServerCall.Listener[ReqT] =
    Option(headers.get(BearerTokenAuth.authorizationKey)) match {
      case Some(value) if MessageDigest.isEqual(value.getBytes(UTF_8), expected) =>
        next.startCall(call, headers)
      case _ =>
        call.close(Status.UNAUTHENTICATED.withDescription("Missing or invalid token."), new Metadata())
        new ServerCall.Listener[ReqT] {}
    }
}
