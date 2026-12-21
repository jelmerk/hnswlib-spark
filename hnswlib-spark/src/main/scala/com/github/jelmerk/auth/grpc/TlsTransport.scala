package com.github.jelmerk.auth.grpc

import java.io.ByteArrayInputStream
import java.nio.charset.StandardCharsets.US_ASCII

import com.github.jelmerk.auth.TlsCertificate
import io.grpc.netty.{GrpcSslContexts, NettyChannelBuilder, NettyServerBuilder}

/** Encrypts gRPC calls with a [[TlsCertificate]], or leaves them in plaintext when there is none. */
private[jelmerk] object TlsTransport {

  /** Configures a server to accept only TLS connections that use the certificate. */
  def configureServer(builder: NettyServerBuilder, tls: Option[TlsCertificate]): NettyServerBuilder =
    tls.fold(builder) { certificate =>
      builder.sslContext(
        GrpcSslContexts.forServer(stream(certificate.certificatePem), stream(certificate.privateKeyPem)).build()
      )
    }

  /** Configures a channel to connect over TLS and trust only the certificate. */
  def configureChannel(builder: NettyChannelBuilder, tls: Option[TlsCertificate]): NettyChannelBuilder =
    tls.fold(builder.usePlaintext()) { certificate =>
      builder
        .sslContext(GrpcSslContexts.forClient().trustManager(stream(certificate.certificatePem)).build())
        .overrideAuthority(TlsCertificate.hostName)
    }

  private def stream(pem: String) = new ByteArrayInputStream(pem.getBytes(US_ASCII))
}
