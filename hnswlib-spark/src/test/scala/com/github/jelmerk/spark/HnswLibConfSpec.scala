package com.github.jelmerk.spark

import scala.concurrent.duration.DurationInt

import org.apache.spark.SparkConf
import org.scalatest.matchers.should.Matchers._
import org.scalatest.wordspec.AnyWordSpec

class HnswLibConfSpec extends AnyWordSpec {

  private def conf(settings: (String, String)*): SparkConf = new SparkConf(false).setAll(settings)

  "GrpcTls" should {

    import HnswLibConf.GrpcTls

    "be disabled by default when Spark does not encrypt its RPC traffic" in {
      GrpcTls.get(conf()) should be(false)
    }

    "follow spark.network.crypto.enabled in auto mode" in {
      GrpcTls.get(conf("spark.network.crypto.enabled" -> "true")) should be(true)
    }

    "follow spark.ssl.rpc.enabled in auto mode" in {
      GrpcTls.get(conf("spark.ssl.rpc.enabled" -> "true")) should be(true)
    }

    "be forced on or off" in {
      GrpcTls.get(conf(GrpcTls.key -> "TRUE")) should be(true)
      GrpcTls.get(conf(GrpcTls.key -> "false", "spark.network.crypto.enabled" -> "true")) should be(false)
    }

    "reject other values" in {
      an[IllegalArgumentException] should be thrownBy GrpcTls.get(conf(GrpcTls.key -> "yes"))
    }
  }

  "ServingStartTimeout" should {

    import HnswLibConf.ServingStartTimeout

    "default to 15 minutes" in {
      ServingStartTimeout.get(conf()) should be(Some(15.minutes))
    }

    "read a duration" in {
      ServingStartTimeout.get(conf(ServingStartTimeout.key -> "90s")) should be(Some(90.seconds))
    }

    "wait indefinitely when set to 0" in {
      ServingStartTimeout.get(conf(ServingStartTimeout.key -> "0")) should be(None)
    }

    "reject a negative duration" in {
      an[IllegalArgumentException] should be thrownBy ServingStartTimeout.get(conf(ServingStartTimeout.key -> "-1s"))
    }
  }
}
