package com.github.jelmerk.auth

import java.security.SecureRandom
import java.util.Base64

/** Bearer token that authenticates the calls between the components of a model.
  *
  * @param value
  *   the secret value of the token
  */
private[jelmerk] final case class BearerToken(value: String) {

  override def toString: String = "BearerToken(****)"
}

private[jelmerk] object BearerToken {

  private val random = new SecureRandom()

  /** Generates a random token. */
  def generate(): BearerToken = {
    val bytes = new Array[Byte](32)
    random.nextBytes(bytes)
    BearerToken(Base64.getUrlEncoder.withoutPadding.encodeToString(bytes))
  }
}
