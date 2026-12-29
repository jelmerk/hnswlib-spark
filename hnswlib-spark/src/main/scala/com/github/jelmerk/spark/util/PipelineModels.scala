package com.github.jelmerk.spark.util

import scala.util.control.NonFatal

import com.github.jelmerk.spark.annotation.Since
import org.apache.spark.ml.{PipelineModel, Transformer}

/** Utilities for pipeline models. */
@Since("2.1.0")
object PipelineModels {

  /** Returns an `AutoCloseable` that closes every stage of `model` that is `AutoCloseable`, including the stages of
    * nested pipeline models. All stages are closed even when closing one of them fails, in which case the first failure
    * is thrown with the others suppressed.
    */
  @Since("2.1.0")
  def closeable(model: PipelineModel): AutoCloseable = new AutoCloseable {
    override def close(): Unit = {
      val failures = closeableStages(model.stages).flatMap { stage =>
        try {
          stage.close()
          None
        } catch {
          case NonFatal(e) => Some(e)
        }
      }

      failures match {
        case first +: others =>
          others.foreach(first.addSuppressed)
          throw first
        case _ =>
      }
    }
  }

  private def closeableStages(stages: Seq[Transformer]): Seq[AutoCloseable] = stages.flatMap {
    case nested: PipelineModel => closeableStages(nested.stages)
    case stage: AutoCloseable  => Seq(stage)
    case _                     => Seq.empty
  }
}
