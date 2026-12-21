package com.github.jelmerk.auth

import java.math.BigInteger
import java.nio.charset.StandardCharsets.US_ASCII
import java.security.{KeyPairGenerator, SecureRandom}
import java.security.spec.ECGenParameterSpec
import java.util.{Base64, Date}
import java.util.concurrent.TimeUnit

import org.bouncycastle.asn1.x500.X500Name
import org.bouncycastle.asn1.x509.{Extension, GeneralName, GeneralNames}
import org.bouncycastle.cert.jcajce.JcaX509v3CertificateBuilder
import org.bouncycastle.operator.jcajce.JcaContentSignerBuilder

/** Secures the calls between the components of a model.
  *
  * @param token
  *   token that authenticates the calls
  * @param tls
  *   certificate that encrypts the calls, if they are encrypted
  */
private[jelmerk] final case class TransportSecurity(token: BearerToken, tls: Option[TlsCertificate])

/** Self-signed certificate and its private key, both PEM encoded.
  *
  * @param certificatePem
  *   the certificate
  * @param privateKeyPem
  *   the PKCS #8 private key
  */
private[jelmerk] final case class TlsCertificate(certificatePem: String, privateKeyPem: String) {

  override def toString: String = "TlsCertificate(****)"
}

private[jelmerk] object TlsCertificate {

  /** Host name the certificate is issued for. */
  val hostName: String = "hnswlib-index"

  private val random = new SecureRandom()

  /** Generates a self-signed certificate for [[hostName]] with a new EC P-256 key. */
  def generate(): TlsCertificate = {
    val keyPairGenerator = KeyPairGenerator.getInstance("EC")
    keyPairGenerator.initialize(new ECGenParameterSpec("secp256r1"), random)
    val keyPair = keyPairGenerator.generateKeyPair()

    val name      = new X500Name(s"CN=$hostName")
    val notBefore = new Date(System.currentTimeMillis() - TimeUnit.DAYS.toMillis(1))
    val notAfter  = new Date(System.currentTimeMillis() + TimeUnit.DAYS.toMillis(3650))
    val serial    = new BigInteger(64, random)

    val holder = new JcaX509v3CertificateBuilder(name, serial, notBefore, notAfter, name, keyPair.getPublic)
      .addExtension(
        Extension.subjectAlternativeName,
        false,
        new GeneralNames(new GeneralName(GeneralName.dNSName, hostName))
      )
      .build(new JcaContentSignerBuilder("SHA256withECDSA").build(keyPair.getPrivate))

    TlsCertificate(pem("CERTIFICATE", holder.getEncoded), pem("PRIVATE KEY", keyPair.getPrivate.getEncoded))
  }

  private def pem(label: String, der: Array[Byte]): String = {
    val body = Base64.getMimeEncoder(64, "\n".getBytes(US_ASCII)).encodeToString(der)
    s"-----BEGIN $label-----\n$body\n-----END $label-----\n"
  }
}
