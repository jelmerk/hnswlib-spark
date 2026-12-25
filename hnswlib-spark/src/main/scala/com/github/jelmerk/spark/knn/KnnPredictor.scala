package com.github.jelmerk.spark.knn

import com.github.jelmerk.index.{Neighbor, ResultMapper}
import org.apache.spark.ml.attribute.{Attribute, BinaryAttribute, NominalAttribute}
import org.apache.spark.ml.linalg.SQLDataTypes.VectorType
import org.apache.spark.ml.linalg.Vectors
import org.apache.spark.ml.param._
import org.apache.spark.ml.param.shared.{HasLabelCol, HasProbabilityCol, HasRawPredictionCol, HasWeightCol}
import org.apache.spark.ml.util.MLWritable
import org.apache.spark.sql.{Dataset, Row}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

/** Ways to weight the vote of a neighbor. */
private[knn] object Weightings {

  /** Every neighbor votes with its instance weight. */
  val Uniform = "uniform"

  /** Every neighbor votes with its instance weight divided by its distance to the query. */
  val Distance = "distance"
}

/** Common params for knn classifiers, knn regressors and their models. */
private[knn] trait KnnPredictionParams extends KnnModelParams {

  /** Param for how the votes of the neighbors are weighted, uniform or distance. Default: uniform
    *
    * @group param
    */
  final val weighting = new Param[String](
    this,
    "weighting",
    "how the votes of the neighbors are weighted, uniform or distance",
    ParamValidators.inArray(Array(Weightings.Uniform, Weightings.Distance))
  )

  /** @group getParam */
  final def getWeighting: String = $(weighting)

  /** Param for the column name for the neighbors of the query. No neighbors are output when unset.
    *
    * @group param
    */
  final val neighborsCol = new Param[String](this, "neighborsCol", "column name for the neighbors of the query")

  /** @group getParam */
  final def getNeighborsCol: String = $(neighborsCol)

  setDefault(weighting -> Weightings.Uniform)

  /** The fields holding the prediction, in the order of the values the result mapper appends after the neighbors. */
  protected def predictionFields: Seq[StructField]

  override protected def outputFields(schema: StructType, identifierDataType: DataType): Seq[StructField] = {
    val neighbors =
      if (isDefined(neighborsCol)) Seq(neighborsField(schema, identifierDataType, getNeighborsCol)) else Seq.empty
    neighbors ++ predictionFields
  }

  protected def validateWeighting(distanceFunctionName: String): Unit =
    if (getWeighting == Weightings.Distance && distanceFunctionName == DistanceFunctionNames.InnerProduct) {
      throw new IllegalArgumentException(
        s"Weighting ${Weightings.Distance} cannot be used with distance function " +
          s"${DistanceFunctionNames.InnerProduct}, because its distances can be negative."
      )
    }
}

/** Common params for knn classifiers and their models. */
private[knn] trait KnnClassificationParams extends KnnPredictionParams with HasRawPredictionCol with HasProbabilityCol {

  override protected def predictionFields: Seq[StructField] =
    Seq(getRawPredictionCol, getProbabilityCol).filter(_.nonEmpty).map(StructField(_, VectorType)) :+
      StructField(getPredictionCol, DoubleType)
}

/** Common params for knn regressors and their models. */
private[knn] trait KnnRegressionParams extends KnnPredictionParams {

  override protected def predictionFields: Seq[StructField] = Seq(StructField(getPredictionCol, DoubleType))
}

/** Params for knn classifiers and regressors. */
private[knn] trait KnnPredictorParams
    extends KnnAlgorithmParams
    with KnnPredictionParams
    with HasLabelCol
    with HasWeightCol

/** Counts of invalid labels and weights, and the largest label, of a dataset. */
private[knn] final case class LabelStatistics(
    invalidWeights: Long,
    missingLabels: Long,
    nonIndexLabels: Long,
    maxLabel: Option[Double]
)

private[knn] object LabelStatistics {

  def apply(dataset: Dataset[_], labelCol: String, weightCol: Option[String]): LabelStatistics = {
    val label   = col(labelCol).cast(DoubleType)
    val invalid = weightCol.map(col(_).cast(DoubleType)).fold(lit(false))(w => w.isNull || isnan(w) || w < 0)
    val missing = label.isNull || isnan(label)

    val row = dataset
      .agg(
        count(when(invalid, 1)),
        count(when(missing, 1)),
        count(when(!missing && (label < 0 || label =!= floor(label)), 1)),
        max(when(!missing, label))
      )
      .head()

    LabelStatistics(
      row.getLong(0),
      row.getLong(1),
      row.getLong(2),
      if (row.isNullAt(3)) None else Some(row.getDouble(3))
    )
  }
}

/** Base class for knn classifiers and regressors. Each item in the index votes for its label.
  *
  * @tparam TModel
  *   type of the model
  */
private[knn] abstract class KnnPredictor[TModel <: KnnPredictionModel[TModel]](uid: String)
    extends KnnAlgorithm[TModel](uid)
    with KnnPredictorParams {

  /** @group setParam */
  def setLabelCol(value: String): this.type = set(labelCol, value)

  /** @group setParam */
  def setWeightCol(value: String): this.type = set(weightCol, value)

  /** @group setParam */
  def setWeighting(value: String): this.type = set(weighting, value)

  /** @group setParam */
  def setNeighborsCol(value: String): this.type = set(neighborsCol, value)

  private def weightColOption: Option[String] =
    if (isDefined(weightCol) && getWeightCol.nonEmpty) Some(getWeightCol) else None

  override protected def labelColumns: Option[LabelColumns] = Some(LabelColumns(getLabelCol, weightColOption))

  override def fit(dataset: Dataset[_]): TModel = {
    val distanceFunctionName =
      if (isSet(distanceFunction)) getDistanceFunction
      else
        initialModelMetadataOption(dataset.sparkSession)
          .flatMap(_.paramMap.distanceFunction)
          .getOrElse(getDistanceFunction)

    validateWeighting(distanceFunctionName)

    val statistics = LabelStatistics(dataset, getLabelCol, weightColOption)

    weightColOption.filter(_ => statistics.invalidWeights > 0).foreach { column =>
      throw new IllegalArgumentException(
        s"Weight column $column holds ${statistics.invalidWeights} weights that are null, NaN or negative."
      )
    }

    if (statistics.missingLabels > 0) {
      throw new IllegalArgumentException(
        s"Label column $getLabelCol holds ${statistics.missingLabels} labels that are null or NaN."
      )
    }

    val configure = prepareModel(dataset, statistics)

    configure(super.fit(dataset))
  }

  /** Validates the labels of the dataset before the indices are built.
    *
    * @return
    *   function that configures the fitted model
    */
  protected def prepareModel(dataset: Dataset[_], statistics: LabelStatistics): TModel => TModel
}

/** Base class for knn classifiers. Labels must be class indices: integers from 0 to the number of classes - 1.
  *
  * @tparam TModel
  *   type of the model
  */
private[knn] abstract class KnnClassifier[TModel <: KnnClassificationModel[TModel]](uid: String)
    extends KnnPredictor[TModel](uid)
    with KnnClassificationParams {

  /** @group setParam */
  def setRawPredictionCol(value: String): this.type = set(rawPredictionCol, value)

  /** @group setParam */
  def setProbabilityCol(value: String): this.type = set(probabilityCol, value)

  override protected def prepareModel(dataset: Dataset[_], statistics: LabelStatistics): TModel => TModel = {
    if (statistics.nonIndexLabels > 0) {
      throw new IllegalArgumentException(
        s"Label column $getLabelCol holds ${statistics.nonIndexLabels} labels that are not class indices. " +
          "Class indices are integers from 0, use StringIndexer to create them."
      )
    }

    val fromData = statistics.maxLabel.fold(0)(_.toInt + 1)

    val fromMetadata = Attribute.fromStructField(dataset.schema(getLabelCol)) match {
      case attribute: NominalAttribute => attribute.getNumValues
      case _: BinaryAttribute          => Some(2)
      case _                           => None
    }

    fromMetadata.filter(_ < fromData).foreach { numValues =>
      throw new IllegalArgumentException(
        s"Label column $getLabelCol holds label ${fromData - 1}, but its metadata declares $numValues classes."
      )
    }

    val fromInitialModel = initialModelMetadataOption(dataset.sparkSession)
      .flatMap(_.paramMap.otherParams)
      .flatMap(_.get("numClasses"))
      .map(_.toInt)

    val numClasses = math.max(fromMetadata.getOrElse(fromData), fromInitialModel.getOrElse(0))

    _.setNumClasses(numClasses)
  }
}

/** Base class for knn regressors.
  *
  * @tparam TModel
  *   type of the model
  */
private[knn] abstract class KnnRegressor[TModel <: KnnRegressionModel[TModel]](uid: String)
    extends KnnPredictor[TModel](uid)
    with KnnRegressionParams {

  override protected def prepareModel(dataset: Dataset[_], statistics: LabelStatistics): TModel => TModel =
    identity
}

/** Base class for knn classification and regression models.
  *
  * @tparam TModel
  *   type of the model
  */
private[knn] abstract class KnnPredictionModel[TModel <: KnnPredictionModel[TModel]]
    extends KnnModelBase[TModel]
    with KnnPredictionParams
    with MLWritable {

  /** @group setParam */
  def setWeighting(value: String): this.type = set(weighting, value)

  /** @group setParam */
  def setNeighborsCol(value: String): this.type = set(neighborsCol, value)

  override protected def validateAndTransformSchema(schema: StructType, identifierDataType: DataType): StructType = {
    get(distanceFunction).foreach(validateWeighting)
    super.validateAndTransformSchema(schema, identifierDataType)
  }
}

/** Base class for knn classification models.
  *
  * @tparam TModel
  *   type of the model
  */
private[knn] abstract class KnnClassificationModel[TModel <: KnnClassificationModel[TModel]]
    extends KnnPredictionModel[TModel]
    with KnnClassificationParams {

  /** Param for the number of classes.
    *
    * @group param
    */
  final val numClassesParam = new IntParam(this, "numClasses", "number of classes", ParamValidators.gtEq(0))

  /** Number of classes the model predicts. */
  def numClasses: Int = $(numClassesParam)

  private[knn] def setNumClasses(value: Int): this.type = set(numClassesParam, value)

  /** @group setParam */
  def setRawPredictionCol(value: String): this.type = set(rawPredictionCol, value)

  /** @group setParam */
  def setProbabilityCol(value: String): this.type = set(probabilityCol, value)

  protected def classificationResultMapper[TId, TDistance]: ResultMapper[TId, TDistance] =
    new ClassificationResultMapper[TId, TDistance](
      numClasses,
      getWeighting,
      isDefined(neighborsCol),
      getRawPredictionCol.nonEmpty,
      getProbabilityCol.nonEmpty
    )
}

/** Base class for knn regression models.
  *
  * @tparam TModel
  *   type of the model
  */
private[knn] abstract class KnnRegressionModel[TModel <: KnnRegressionModel[TModel]]
    extends KnnPredictionModel[TModel]
    with KnnRegressionParams {

  protected def regressionResultMapper[TId, TDistance]: ResultMapper[TId, TDistance] =
    new RegressionResultMapper[TId, TDistance](getWeighting, isDefined(neighborsCol))
}

private[knn] object Votes {

  /** The vote of every neighbor, in the order of the neighbors.
    *
    * With distance weighting, a neighbor votes with its weight divided by its distance. When neighbors are at distance
    * 0, only they vote, each with its weight.
    */
  def apply[TId, TDistance](
      neighbors: scala.collection.Seq[Neighbor[TId, TDistance]],
      weighting: String
  ): scala.collection.Seq[Double] =
    if (weighting == Weightings.Distance) {
      val distances = neighbors.map(neighbor => toDouble(neighbor.distance))

      distances.find(_ < 0).foreach { distance =>
        throw new IllegalArgumentException(
          s"Weighting ${Weightings.Distance} needs distances of at least 0, but a neighbor is at distance $distance."
        )
      }

      if (distances.exists(_ <= 0)) {
        neighbors.zip(distances).map { case (neighbor, distance) => if (distance <= 0) neighbor.weight else 0.0 }
      } else {
        neighbors.zip(distances).map { case (neighbor, distance) => neighbor.weight / distance }
      }
    } else {
      neighbors.map(_.weight)
    }

  private def toDouble(distance: Any): Double = distance match {
    case value: Float  => value.toDouble
    case value: Double => value
    case other         => throw new IllegalArgumentException(s"Cannot weight by a distance of type ${other.getClass}.")
  }

  def neighborRows[TId, TDistance](
      neighbors: scala.collection.Seq[Neighbor[TId, TDistance]]
  ): scala.collection.Seq[Row] =
    neighbors.map(neighbor => Row(neighbor.id, neighbor.distance))
}

/** Appends the neighbors when requested, then the raw prediction and probability when requested, then the predicted
  * class. A query whose neighbors cast no votes gets null for all three.
  */
private[knn] final class ClassificationResultMapper[TId, TDistance](
    numClasses: Int,
    weighting: String,
    includeNeighbors: Boolean,
    includeRawPrediction: Boolean,
    includeProbability: Boolean
) extends ResultMapper[TId, TDistance] {

  override def includeLabels: Boolean = true

  override def map(
      query: Row,
      neighbors: scala.collection.Seq[Neighbor[TId, TDistance]]
  ): scala.collection.Seq[Any] = {
    val votes = Votes(neighbors, weighting)

    val classes = neighbors.map { neighbor =>
      val label = neighbor.label.toInt
      if (label < 0 || label >= numClasses) {
        throw new IllegalStateException(
          s"Neighbor ${neighbor.id} has label ${neighbor.label}, but the model has $numClasses classes."
        )
      }
      label
    }

    val raw = new Array[Double](numClasses)
    classes.zip(votes).foreach { case (label, vote) => raw(label) += vote }

    val total = raw.sum

    val (rawPrediction, probability, prediction) =
      if (total > 0) {
        val maxVote    = raw.max
        val prediction = classes.find(label => raw(label) >= maxVote).getOrElse(raw.indexOf(maxVote))
        (Vectors.dense(raw), Vectors.dense(raw.map(_ / total)), prediction.toDouble)
      } else {
        (null, null, null)
      }

    val neighborValues: Seq[Any]      = if (includeNeighbors) Seq(Votes.neighborRows(neighbors)) else Seq.empty
    val rawPredictionValues: Seq[Any] = if (includeRawPrediction) Seq(rawPrediction) else Seq.empty
    val probabilityValues: Seq[Any]   = if (includeProbability) Seq(probability) else Seq.empty

    neighborValues ++ rawPredictionValues ++ probabilityValues :+ prediction
  }
}

/** Appends the neighbors when requested, then the weighted mean of the labels of the neighbors. A query whose neighbors
  * cast no votes gets null.
  */
private[knn] final class RegressionResultMapper[TId, TDistance](weighting: String, includeNeighbors: Boolean)
    extends ResultMapper[TId, TDistance] {

  override def includeLabels: Boolean = true

  override def map(
      query: Row,
      neighbors: scala.collection.Seq[Neighbor[TId, TDistance]]
  ): scala.collection.Seq[Any] = {
    val votes = Votes(neighbors, weighting)
    val total = votes.sum

    val prediction =
      if (total > 0) neighbors.zip(votes).map { case (neighbor, vote) => neighbor.label * vote }.sum / total
      else null

    val neighborValues: Seq[Any] = if (includeNeighbors) Seq(Votes.neighborRows(neighbors)) else Seq.empty

    neighborValues :+ prediction
  }
}
