package com.github.jelmerk.spark.util

import org.apache.spark.ml.{PipelineModel, Transformer}
import org.apache.spark.ml.param.ParamMap
import org.apache.spark.sql.{DataFrame, Dataset}
import org.apache.spark.sql.types.StructType
import org.scalatest.matchers.should.Matchers._
import org.scalatest.wordspec.AnyWordSpec

class PipelineModelsSpec extends AnyWordSpec {

  private class Stage extends Transformer {
    override val uid: String = "stage"

    var closed = false

    override def transform(dataset: Dataset[_]): DataFrame       = dataset.toDF()
    override def transformSchema(schema: StructType): StructType = schema
    override def copy(extra: ParamMap): Transformer              = this
  }

  private class CloseableStage(failure: Option[RuntimeException] = None) extends Stage with AutoCloseable {
    override def close(): Unit = {
      closed = true
      failure.foreach(e => throw e)
    }
  }

  private def pipeline(stages: Transformer*): PipelineModel = {
    val constructor = classOf[PipelineModel].getDeclaredConstructor(classOf[String], classOf[Array[Transformer]])
    constructor.setAccessible(true)
    constructor.newInstance("pipeline", stages.toArray)
  }

  "PipelineModels.closeable" should {

    "close every closeable stage, including those of nested pipelines" in {
      val first  = new CloseableStage()
      val plain  = new Stage
      val nested = new CloseableStage()

      PipelineModels.closeable(pipeline(first, plain, pipeline(nested))).close()

      first.closed should be(true)
      plain.closed should be(false)
      nested.closed should be(true)
    }

    "close the other stages when one fails and throw the first failure" in {
      val firstFailure  = new RuntimeException("first")
      val secondFailure = new RuntimeException("second")
      val first         = new CloseableStage(Some(firstFailure))
      val second        = new CloseableStage(Some(secondFailure))
      val third         = new CloseableStage()

      val thrown = the[RuntimeException] thrownBy PipelineModels.closeable(pipeline(first, second, third)).close()

      thrown should be theSameInstanceAs firstFailure
      thrown.getSuppressed.toSeq should be(Seq(secondFailure))
      third.closed should be(true)
    }
  }
}
