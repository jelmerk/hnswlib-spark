package com.github.jelmerk.spark.knn

import java.util.Locale

import org.apache.spark.SparkConf

/** Decides whether the gRPC traffic between the components of a model is encrypted with TLS. */
private[knn] object GrpcTls {

  /** Spark setting that is auto, true or false. auto follows whether Spark encrypts its RPC traffic. */
  val settingKey: String = "spark.hnswlib.grpc.tls"

  /** Returns whether to encrypt the gRPC traffic for the given Spark configuration. */
  def enabled(conf: SparkConf): Boolean = conf.get(settingKey, "auto").trim.toLowerCase(Locale.ROOT) match {
    case "auto" =>
      conf.getBoolean("spark.network.crypto.enabled", defaultValue = false) ||
      conf.getBoolean("spark.ssl.rpc.enabled", defaultValue = false)
    case "true"  => true
    case "false" => false
    case other   => throw new IllegalArgumentException(s"$settingKey must be auto, true or false, but was $other.")
  }
}
