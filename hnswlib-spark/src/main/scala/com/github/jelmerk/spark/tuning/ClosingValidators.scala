package com.github.jelmerk.spark.tuning

import java.util.concurrent.atomic.AtomicReference

import com.github.jelmerk.spark.util.PipelineModels
import org.apache.spark.ml.{Estimator, Model, PipelineModel}
import org.apache.spark.ml.param.ParamMap
import org.apache.spark.ml.tuning.{CrossValidator, CrossValidatorModel, TrainValidationSplit, TrainValidationSplitModel}
import org.apache.spark.ml.util.{Identifiable, MLReadable, MLReader, MLWriter}
import org.apache.spark.sql.Dataset
import org.apache.spark.sql.types.StructType

/** Wraps an estimator so that fitting a model closes the model fitted before it. Copies share the last fitted model. */
private[tuning] final class ClosingEstimator[M <: Model[M]](
    val estimator: Estimator[M],
    lastFitted: AtomicReference[Option[Model[_]]],
    override val uid: String
) extends Estimator[M] {

  def this(estimator: Estimator[M]) =
    this(estimator, new AtomicReference(None), Identifiable.randomUID("closing_estimator"))

  override def fit(dataset: Dataset[_]): M = {
    closeLastFitted()
    val model = estimator.fit(dataset)
    lastFitted.set(Some(model))
    model
  }

  /** Closes the last fitted model, if it holds resources. */
  def closeLastFitted(): Unit =
    lastFitted.getAndSet(None).foreach {
      case pipelineModel: PipelineModel => PipelineModels.closeable(pipelineModel).close()
      case closeable: AutoCloseable     => closeable.close()
      case _                            =>
    }

  override def copy(extra: ParamMap): ClosingEstimator[M] =
    new ClosingEstimator[M](estimator.copy(extra), lastFitted, uid)

  override def transformSchema(schema: StructType): StructType = estimator.transformSchema(schema)
}

private[tuning] object ClosingValidation {

  private def closingEstimator[M <: Model[M]](estimator: Estimator[M]): ClosingEstimator[M] =
    new ClosingEstimator[M](estimator)

  def check(parallelism: Int, collectSubModels: Boolean): Unit = {
    if (parallelism != 1) {
      throw new IllegalArgumentException(
        s"Parallelism must be 1, because every model is closed before the next one is fitted, but it is $parallelism."
      )
    }
    if (collectSubModels) {
      throw new IllegalArgumentException(
        "Sub models cannot be collected, because every model is closed before the next one is fitted."
      )
    }
  }

  /** Fits with the estimator wrapped in a [[ClosingEstimator]]. Only the best model is left open. */
  def fit[R](estimator: Estimator[_])(fitWith: Estimator[_] => R): R = {
    val closing   = closingEstimator(estimator.asInstanceOf[Estimator[M] forSome { type M <: Model[M] }])
    var succeeded = false
    try {
      val result = fitWith(closing)
      succeeded = true
      result
    } finally {
      if (!succeeded) closing.closeLastFitted()
    }
  }
}

object ClosingCrossValidator extends MLReadable[ClosingCrossValidator] {

  override def read: MLReader[ClosingCrossValidator] = new MLReader[ClosingCrossValidator] {
    override def load(path: String): ClosingCrossValidator =
      new ClosingCrossValidator(CrossValidator.load(path))
  }
}

/** A [[CrossValidator]] that closes every model it fits, except the best model, before it fits the next one. Use it to
  * tune estimators whose models hold cluster resources until they are closed, such as the knn estimators of this
  * library. Models are fitted one at a time, so parallelism must be 1, and sub models cannot be collected.
  *
  * It is saved as a [[CrossValidator]].
  */
class ClosingCrossValidator(override val uid: String) extends CrossValidator(uid) {

  def this() = this(Identifiable.randomUID("closing_cv"))

  private def this(validator: CrossValidator) = {
    this(validator.uid)
    validator.extractParamMap().toSeq.foreach(set(_))
  }

  override def fit(dataset: Dataset[_]): CrossValidatorModel = {
    ClosingValidation.check(getParallelism, getCollectSubModels)

    ClosingValidation.fit(getEstimator) { closing =>
      val model = copyValues(new CrossValidator(uid)).setEstimator(closing).fit(dataset)
      model.copy(ParamMap(model.estimator -> getEstimator)).setParent(this)
    }
  }

  override def copy(extra: ParamMap): ClosingCrossValidator = super.copy(extra).asInstanceOf[ClosingCrossValidator]

  override def write: MLWriter = copyValues(new CrossValidator(uid)).write
}

object ClosingTrainValidationSplit extends MLReadable[ClosingTrainValidationSplit] {

  override def read: MLReader[ClosingTrainValidationSplit] = new MLReader[ClosingTrainValidationSplit] {
    override def load(path: String): ClosingTrainValidationSplit =
      new ClosingTrainValidationSplit(TrainValidationSplit.load(path))
  }
}

/** A [[TrainValidationSplit]] that closes every model it fits, except the best model, before it fits the next one. Use
  * it to tune estimators whose models hold cluster resources until they are closed, such as the knn estimators of this
  * library. Models are fitted one at a time, so parallelism must be 1, and sub models cannot be collected.
  *
  * It is saved as a [[TrainValidationSplit]].
  */
class ClosingTrainValidationSplit(override val uid: String) extends TrainValidationSplit(uid) {

  def this() = this(Identifiable.randomUID("closing_tvs"))

  private def this(validator: TrainValidationSplit) = {
    this(validator.uid)
    validator.extractParamMap().toSeq.foreach(set(_))
  }

  override def fit(dataset: Dataset[_]): TrainValidationSplitModel = {
    ClosingValidation.check(getParallelism, getCollectSubModels)

    ClosingValidation.fit(getEstimator) { closing =>
      val model = copyValues(new TrainValidationSplit(uid)).setEstimator(closing).fit(dataset)
      model.copy(ParamMap(model.estimator -> getEstimator)).setParent(this)
    }
  }

  override def copy(extra: ParamMap): ClosingTrainValidationSplit =
    super.copy(extra).asInstanceOf[ClosingTrainValidationSplit]

  override def write: MLWriter = copyValues(new TrainValidationSplit(uid)).write
}
