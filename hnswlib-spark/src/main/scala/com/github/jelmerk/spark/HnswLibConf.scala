package com.github.jelmerk.spark

import java.util.Locale

import scala.concurrent.duration.{DurationLong, FiniteDuration}

import org.apache.spark.SparkConf

/** A Spark setting of hnswlib spark, read from a [[org.apache.spark.SparkConf]]. */
private[spark] sealed abstract class HnswLibConfEntry[T](val key: String) {

  def get(conf: SparkConf): T
}

/** The Spark settings of hnswlib spark. */
private[spark] object HnswLibConf {

  /** Whether the gRPC traffic between the components of a model is encrypted with TLS. auto, true or false, where auto
    * follows whether Spark encrypts its RPC traffic.
    */
  object GrpcTls extends HnswLibConfEntry[Boolean]("spark.hnswlib.grpc.tls") {

    override def get(conf: SparkConf): Boolean = conf.get(key, "auto").trim.toLowerCase(Locale.ROOT) match {
      case "auto" =>
        conf.getBoolean("spark.network.crypto.enabled", defaultValue = false) ||
        conf.getBoolean("spark.ssl.rpc.enabled", defaultValue = false)
      case "true"  => true
      case "false" => false
      case other   => throw new IllegalArgumentException(s"$key must be auto, true or false, but was $other.")
    }
  }

  /** How long the index servers of a model may wait for free cores before fitting or loading the model fails. A
    * duration such as 15min or 90s, where 0, read as None, waits indefinitely.
    */
  object ServingStartTimeout extends HnswLibConfEntry[Option[FiniteDuration]]("spark.hnswlib.serving.startTimeout") {

    override def get(conf: SparkConf): Option[FiniteDuration] = {
      val seconds = conf.getTimeAsSeconds(key, "15min")
      if (seconds < 0) {
        throw new IllegalArgumentException(s"$key must not be negative, but was ${conf.get(key)}.")
      }
      if (seconds == 0) None else Some(seconds.seconds)
    }
  }
}
