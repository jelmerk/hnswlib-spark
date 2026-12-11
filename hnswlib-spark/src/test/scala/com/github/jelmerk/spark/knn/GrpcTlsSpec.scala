package com.github.jelmerk.spark.knn

import org.apache.spark.SparkConf
import org.scalatest.matchers.should.Matchers._
import org.scalatest.wordspec.AnyWordSpec

class GrpcTlsSpec extends AnyWordSpec {

  private def conf(settings: (String, String)*): SparkConf = new SparkConf(false).setAll(settings)

  "GrpcTls" should {

    "be disabled by default when Spark does not encrypt its RPC traffic" in {
      GrpcTls.enabled(conf()) should be(false)
    }

    "follow spark.network.crypto.enabled in auto mode" in {
      GrpcTls.enabled(conf("spark.network.crypto.enabled" -> "true")) should be(true)
    }

    "follow spark.ssl.rpc.enabled in auto mode" in {
      GrpcTls.enabled(conf("spark.ssl.rpc.enabled" -> "true")) should be(true)
    }

    "be forced on or off" in {
      GrpcTls.enabled(conf(GrpcTls.settingKey -> "TRUE")) should be(true)
      GrpcTls.enabled(conf(GrpcTls.settingKey -> "false", "spark.network.crypto.enabled" -> "true")) should be(false)
    }

    "reject other values" in {
      an[IllegalArgumentException] should be thrownBy GrpcTls.enabled(conf(GrpcTls.settingKey -> "yes"))
    }
  }
}
