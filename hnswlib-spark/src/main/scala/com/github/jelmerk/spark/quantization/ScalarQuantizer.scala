package com.github.jelmerk.spark.quantization

import com.github.jelmerk.hnswlib.core.quantization.{ScalarQuantizer => CoreScalarQuantizer}
import com.github.jelmerk.spark.annotation.Since
import org.apache.spark.ml.{Estimator, Model}
import org.apache.spark.ml.linalg.{DenseVector, Vector}
import org.apache.spark.ml.linalg.SQLDataTypes.VectorType
import org.apache.spark.ml.param._
import org.apache.spark.ml.param.shared.{HasInputCol, HasOutputCol, HasSeed}
import org.apache.spark.ml.util.{DefaultParamsReadable, DefaultParamsWritable, Identifiable}
import org.apache.spark.sql.{Column, DataFrame, Dataset}
import org.apache.spark.sql.functions.{col, explode, udf}
import org.apache.spark.sql.types._

/** Params for [[ScalarQuantizer]] and [[ScalarQuantizerModel]]. */
@SuppressWarnings(Array("CollectionIndexOnNonIndexedSeq"))
private[quantization] trait ScalarQuantizerParams extends Params with HasInputCol with HasOutputCol {

  /** Validates the input column and appends the output column to the schema. */
  protected def validateAndTransformSchema(schema: StructType): StructType = {
    if (schema.fieldNames.contains(getOutputCol)) {
      throw new IllegalArgumentException(s"Output column $getOutputCol already exists.")
    }

    if (!schema.fieldNames.contains(getInputCol)) {
      throw new IllegalArgumentException(s"Input column $getInputCol does not exist.")
    }

    schema(getInputCol).dataType match {
      case VectorType | ArrayType(FloatType, _) | ArrayType(DoubleType, _) =>
      case _                                                               =>
        throw new IllegalArgumentException(s"Input column $getInputCol must be a float array, double array or vector.")
    }

    schema.add(getOutputCol, Sq8Vector.dataType, nullable = true)
  }

  /** Returns a column with the values of the input column as float arrays. */
  protected def floatValues(schema: StructType): Column = {
    val values = schema(getInputCol).dataType match {
      case VectorType               => udf((v: Vector) => Option(v).map(toFloats).orNull)
      case ArrayType(DoubleType, _) => udf((v: Seq[Double]) => Option(v).map(_.map(_.toFloat).toArray).orNull)
      case _                        => udf((v: Seq[Float]) => Option(v).map(_.toArray).orNull)
    }
    values(col(getInputCol))
  }

  private def toFloats(vector: Vector): Array[Float] = vector match {
    case v: DenseVector => v.values.map(_.toFloat)
    case _              => throw new IllegalArgumentException(s"Input column $getInputCol contains a sparse vector.")
  }
}

/** Quantizes vectors to one byte per dimension.
  *
  * Fitting computes one range for all dimensions from the quantiles of all values. Each value is then mapped to one of
  * 256 steps within that range. The output column holds [[Sq8Vector]] values, which `HnswSimilarity` and
  * `BruteForceSimilarity` index and search with the `euclidean` and `inner-product` distance functions. Queries must be
  * transformed by the same model as the items.
  *
  * {{{
  * val pipeline = new Pipeline().setStages(
  *   Array(
  *     new Normalizer().setInputCol("features").setOutputCol("normalized"),
  *     new ScalarQuantizer().setInputCol("normalized").setOutputCol("quantized"),
  *     new HnswSimilarity()
  *       .setIdentifierCol("id")
  *       .setFeaturesCol("quantized")
  *       .setDistanceFunction("inner-product")
  *       .setNumPartitions(2)
  *       .setNumThreads(2)
  *   )
  * )
  * }}}
  *
  * @see
  *   [[https://www.hnswlib-spark.org/docs/user_guide/reducing_memory.html#quantizing-vectors Quantizing vectors]]
  * @param uid
  *   identifier
  */
@Since("2.1.0")
class ScalarQuantizer(override val uid: String)
    extends Estimator[ScalarQuantizerModel]
    with ScalarQuantizerParams
    with HasSeed
    with DefaultParamsWritable {

  @Since("2.1.0")
  def this() = this(Identifiable.randomUID("sq8"))

  /** Param for the share of values that falls within the range, centered on the median. Default: 0.9999
    *
    * @group param
    */
  @Since("2.1.0")
  final val confidenceInterval = new DoubleParam(
    this,
    "confidenceInterval",
    "share of values that falls within the range, centered on the median",
    ParamValidators.inRange(0, 1, lowerInclusive = false, upperInclusive = true)
  )

  /** @group getParam */
  @Since("2.1.0")
  final def getConfidenceInterval: Double = $(confidenceInterval)

  /** Param for the number of vectors the range is computed from. Fitting on more vectors than this computes the range
    * from a random sample of about this many vectors. Default: 25000
    *
    * @group param
    */
  @Since("2.1.0")
  final val sampleSize =
    new IntParam(this, "sampleSize", "number of vectors the range is computed from", ParamValidators.gt(0))

  /** @group getParam */
  @Since("2.1.0")
  final def getSampleSize: Int = $(sampleSize)

  setDefault(confidenceInterval -> CoreScalarQuantizer.DEFAULT_CONFIDENCE_INTERVAL, sampleSize -> 25000)

  /** @group setParam */
  @Since("2.1.0")
  def setInputCol(value: String): this.type = set(inputCol, value)

  /** @group setParam */
  @Since("2.1.0")
  def setOutputCol(value: String): this.type = set(outputCol, value)

  /** @group setParam */
  @Since("2.1.0")
  def setSeed(value: Long): this.type = set(seed, value)

  /** @group setParam */
  @Since("2.1.0")
  def setConfidenceInterval(value: Double): this.type = set(confidenceInterval, value)

  /** @group setParam */
  @Since("2.1.0")
  def setSampleSize(value: Int): this.type = set(sampleSize, value)

  override def fit(dataset: Dataset[_]): ScalarQuantizerModel = {
    transformSchema(dataset.schema)

    val values = dataset.select(floatValues(dataset.schema).as("values")).where(col("values").isNotNull)

    val dimensions = values
      .head(1)
      .headOption
      .map(_.getSeq[Float](0).size)
      .getOrElse(throw new IllegalArgumentException(s"Input column $getInputCol has no vectors."))

    val lower = (1 - getConfidenceInterval) / 2
    val upper = 1 - lower

    val count  = values.count()
    val sample =
      if (count > getSampleSize) values.sample(withReplacement = false, getSampleSize.toDouble / count, getSeed)
      else values

    val Array(minimum, maximum) =
      sample.select(explode(col("values")).as("value")).stat.approxQuantile("value", Array(lower, upper), 0.001)

    copyValues(
      new ScalarQuantizerModel(uid)
        .setMinimum(minimum)
        .setMaximum(maximum)
        .setDimensions(dimensions)
        .setParent(this)
    )
  }

  override def transformSchema(schema: StructType): StructType = validateAndTransformSchema(schema)

  override def copy(extra: ParamMap): ScalarQuantizer = defaultCopy(extra)
}

@Since("2.1.0")
object ScalarQuantizer extends DefaultParamsReadable[ScalarQuantizer]

/** Model fitted by [[ScalarQuantizer]]. Transforms vectors into [[Sq8Vector]] codes.
  *
  * @param uid
  *   identifier
  */
@Since("2.1.0")
class ScalarQuantizerModel(override val uid: String)
    extends Model[ScalarQuantizerModel]
    with ScalarQuantizerParams
    with DefaultParamsWritable {

  /** Param for the lower end of the range.
    *
    * @group param
    */
  @Since("2.1.0")
  final val minimum = new DoubleParam(this, "minimum", "lower end of the range")

  /** @group getParam */
  @Since("2.1.0")
  final def getMinimum: Double = $(minimum)

  /** Param for the upper end of the range.
    *
    * @group param
    */
  @Since("2.1.0")
  final val maximum = new DoubleParam(this, "maximum", "upper end of the range")

  /** @group getParam */
  @Since("2.1.0")
  final def getMaximum: Double = $(maximum)

  /** Param for the number of dimensions of the vectors.
    *
    * @group param
    */
  @Since("2.1.0")
  final val dimensions =
    new IntParam(this, "dimensions", "number of dimensions of the vectors", ParamValidators.gt(0))

  /** @group getParam */
  @Since("2.1.0")
  final def getDimensions: Int = $(dimensions)

  /** @group setParam */
  @Since("2.1.0")
  def setInputCol(value: String): this.type = set(inputCol, value)

  /** @group setParam */
  @Since("2.1.0")
  def setOutputCol(value: String): this.type = set(outputCol, value)

  private[quantization] def setMinimum(value: Double): this.type = set(minimum, value)

  private[quantization] def setMaximum(value: Double): this.type = set(maximum, value)

  private[quantization] def setDimensions(value: Int): this.type = set(dimensions, value)

  /** Identifies the codes this model produces: two models with the same fingerprint encode vectors the same way. */
  @Since("2.1.0")
  def fingerprint: String =
    Seq(QuantizerTypes.Sq8, getDimensions, getMinimum, getMaximum).mkString(":")

  /** Encodes a single vector. */
  @Since("2.1.0")
  def encode(vector: Array[Float]): Sq8Vector = ScalarQuantizerModel.encode(quantizer, vector)

  override def transform(dataset: Dataset[_]): DataFrame = {
    transformSchema(dataset.schema)

    val broadcastQuantizer = dataset.sparkSession.sparkContext.broadcast(quantizer)
    val encode             = udf { values: Seq[Float] =>
      Option(values).map(v => ScalarQuantizerModel.encode(broadcastQuantizer.value, v.toArray)).orNull
    }
    val metadata = QuantizerMetadata(QuantizerTypes.Sq8, fingerprint, getDimensions).toMetadata

    dataset.select(col("*"), encode(floatValues(dataset.schema)).as(getOutputCol, metadata))
  }

  override def transformSchema(schema: StructType): StructType = validateAndTransformSchema(schema)

  override def copy(extra: ParamMap): ScalarQuantizerModel =
    copyValues(new ScalarQuantizerModel(uid), extra).setParent(parent)

  @transient private lazy val quantizer: CoreScalarQuantizer =
    CoreScalarQuantizer.create(getMinimum.toFloat, getMaximum.toFloat, getDimensions)
}

@Since("2.1.0")
object ScalarQuantizerModel extends DefaultParamsReadable[ScalarQuantizerModel] {

  private def encode(quantizer: CoreScalarQuantizer, vector: Array[Float]): Sq8Vector = {
    val encoded = quantizer.encode(vector)
    Sq8Vector(encoded.code, encoded.scale, encoded.correction)
  }
}
