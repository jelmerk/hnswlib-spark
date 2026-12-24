package com.github.jelmerk.spark.quantization

import org.apache.spark.broadcast.Broadcast
import org.apache.spark.ml.{Estimator, Model}
import org.apache.spark.ml.linalg.{DenseVector, Vector}
import org.apache.spark.ml.linalg.SQLDataTypes.VectorType
import org.apache.spark.ml.param._
import org.apache.spark.ml.param.shared.{HasInputCol, HasOutputCol, HasSeed}
import org.apache.spark.ml.util.{DefaultParamsReadable, DefaultParamsWritable, Identifiable}
import org.apache.spark.sql.{Column, DataFrame, Dataset}
import org.apache.spark.sql.expressions.UserDefinedFunction
import org.apache.spark.sql.functions.{col, explode, udf}
import org.apache.spark.sql.types._

/** Params for [[ScalarQuantizer]] and [[ScalarQuantizerModel]]. */
@SuppressWarnings(Array("CollectionIndexOnNonIndexedSeq"))
private[quantization] trait ScalarQuantizerParams extends Params with HasInputCol with HasOutputCol with HasSeed {

  /** Param for whether vectors are randomly rotated before they are quantized. Default: true
    *
    * @group param
    */
  final val rotate = new BooleanParam(this, "rotate", "whether vectors are randomly rotated before they are quantized")

  /** @group getParam */
  final def getRotate: Boolean = $(rotate)

  setDefault(rotate -> true)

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
  * `BruteForceSimilarity` index and search with the `sq8-euclidean` and `sq8-inner-product` distance functions. Queries
  * must be transformed by the same model as the items.
  *
  * @param uid
  *   identifier
  */
class ScalarQuantizer(override val uid: String)
    extends Estimator[ScalarQuantizerModel]
    with ScalarQuantizerParams
    with DefaultParamsWritable {

  def this() = this(Identifiable.randomUID("sq8"))

  /** Param for the share of values that falls within the range, centered on the median. Default: `1 - 1 / (d + 1)` for
    * vectors with `d` dimensions
    *
    * @group param
    */
  final val confidenceInterval = new DoubleParam(
    this,
    "confidenceInterval",
    "share of values that falls within the range, centered on the median",
    ParamValidators.inRange(0, 1, lowerInclusive = false, upperInclusive = true)
  )

  /** @group getParam */
  final def getConfidenceInterval: Double = $(confidenceInterval)

  /** Param for the number of vectors the range is computed from. Fitting on more vectors than this computes the range
    * from a random sample of about this many vectors. Default: 25000
    *
    * @group param
    */
  final val sampleSize =
    new IntParam(this, "sampleSize", "number of vectors the range is computed from", ParamValidators.gt(0))

  /** @group getParam */
  final def getSampleSize: Int = $(sampleSize)

  setDefault(sampleSize -> 25000)

  /** @group setParam */
  def setInputCol(value: String): this.type = set(inputCol, value)

  /** @group setParam */
  def setOutputCol(value: String): this.type = set(outputCol, value)

  /** @group setParam */
  def setRotate(value: Boolean): this.type = set(rotate, value)

  /** @group setParam */
  def setSeed(value: Long): this.type = set(seed, value)

  /** @group setParam */
  def setConfidenceInterval(value: Double): this.type = set(confidenceInterval, value)

  /** @group setParam */
  def setSampleSize(value: Int): this.type = set(sampleSize, value)

  override def fit(dataset: Dataset[_]): ScalarQuantizerModel = {
    transformSchema(dataset.schema)

    val values = dataset.select(floatValues(dataset.schema).as("values")).where(col("values").isNotNull)

    val dimensions = values
      .head(1)
      .headOption
      .map(_.getSeq[Float](0).size)
      .getOrElse(throw new IllegalArgumentException(s"Input column $getInputCol has no vectors."))

    val rotation =
      if (getRotate) Some(dataset.sparkSession.sparkContext.broadcast(RandomRotation(dimensions, getSeed)))
      else None

    try {
      val interval = get(confidenceInterval).getOrElse(1 - 1d / (dimensions + 1))
      val lower    = (1 - interval) / 2
      val upper    = 1 - lower
      val rotated  = rotation.fold(col("values"))(r => rotateValues(r)(col("values")))

      val count  = values.count()
      val sample =
        if (count > getSampleSize) values.sample(withReplacement = false, getSampleSize.toDouble / count, getSeed)
        else values

      val Array(minimum, maximum) =
        sample.select(explode(rotated).as("value")).stat.approxQuantile("value", Array(lower, upper), 0.001)

      copyValues(
        new ScalarQuantizerModel(uid)
          .setMinimum(minimum)
          .setMaximum(maximum)
          .setDimensions(dimensions)
          .setParent(this)
      )
    } finally {
      rotation.foreach(_.destroy())
    }
  }

  override def transformSchema(schema: StructType): StructType = validateAndTransformSchema(schema)

  override def copy(extra: ParamMap): ScalarQuantizer = defaultCopy(extra)

  private def rotateValues(rotation: Broadcast[RandomRotation]): UserDefinedFunction =
    udf((values: Seq[Float]) => rotation.value.rotate(values.toArray))
}

object ScalarQuantizer extends DefaultParamsReadable[ScalarQuantizer]

/** Model fitted by [[ScalarQuantizer]]. Transforms vectors into [[Sq8Vector]] codes.
  *
  * @param uid
  *   identifier
  */
class ScalarQuantizerModel(override val uid: String)
    extends Model[ScalarQuantizerModel]
    with ScalarQuantizerParams
    with DefaultParamsWritable {

  /** Param for the lower end of the range.
    *
    * @group param
    */
  final val minimum = new DoubleParam(this, "minimum", "lower end of the range")

  /** @group getParam */
  final def getMinimum: Double = $(minimum)

  /** Param for the upper end of the range.
    *
    * @group param
    */
  final val maximum = new DoubleParam(this, "maximum", "upper end of the range")

  /** @group getParam */
  final def getMaximum: Double = $(maximum)

  /** Param for the number of dimensions of the vectors.
    *
    * @group param
    */
  final val dimensions =
    new IntParam(this, "dimensions", "number of dimensions of the vectors", ParamValidators.gt(0))

  /** @group getParam */
  final def getDimensions: Int = $(dimensions)

  /** @group setParam */
  def setInputCol(value: String): this.type = set(inputCol, value)

  /** @group setParam */
  def setOutputCol(value: String): this.type = set(outputCol, value)

  private[quantization] def setMinimum(value: Double): this.type = set(minimum, value)

  private[quantization] def setMaximum(value: Double): this.type = set(maximum, value)

  private[quantization] def setDimensions(value: Int): this.type = set(dimensions, value)

  /** Identifies the codes this model produces: two models with the same fingerprint encode vectors the same way. */
  def fingerprint: String =
    Seq(QuantizerTypes.Sq8, getDimensions, getMinimum, getMaximum, getRotate, getSeed).mkString(":")

  /** Encodes a single vector. */
  def encode(vector: Array[Float]): Sq8Vector = encoder.encode(vector)

  override def transform(dataset: Dataset[_]): DataFrame = {
    transformSchema(dataset.schema)

    val broadcastEncoder = dataset.sparkSession.sparkContext.broadcast(encoder)
    val encode   = udf((values: Seq[Float]) => Option(values).map(v => broadcastEncoder.value.encode(v.toArray)).orNull)
    val metadata = QuantizerMetadata(QuantizerTypes.Sq8, fingerprint, getDimensions).toMetadata

    dataset.select(col("*"), encode(floatValues(dataset.schema)).as(getOutputCol, metadata))
  }

  override def transformSchema(schema: StructType): StructType = validateAndTransformSchema(schema)

  override def copy(extra: ParamMap): ScalarQuantizerModel =
    copyValues(new ScalarQuantizerModel(uid), extra).setParent(parent)

  @transient private lazy val encoder: Sq8Encoder = Sq8Encoder(
    getMinimum.toFloat,
    getMaximum.toFloat,
    getDimensions,
    if (getRotate) Some(RandomRotation(getDimensions, getSeed)) else None
  )
}

object ScalarQuantizerModel extends DefaultParamsReadable[ScalarQuantizerModel]

/** Encodes vectors into [[Sq8Vector]] codes.
  *
  * A value `v` is stored as step `q = round((v - minimum) / scale)`, clamped to 0 to 255, so it is approximated by
  * `minimum + scale · q` with rounding error `e = v - minimum - scale · q`. The inner product of two vectors is then
  * approximated by `scale² · Σ qa · qb + ca + cb`, where `c = Σ minimum · (v - minimum / 2) + Σ e · scale · q` is the
  * correction of each vector. The first sum accounts exactly for the terms of the inner product that involve the
  * minimum, the second approximates the cross terms of rounding error and steps with the vector's own steps.
  */
private[quantization] final case class Sq8Encoder(
    minimum: Float,
    maximum: Float,
    dimensions: Int,
    rotation: Option[RandomRotation]
) {

  private val scale = if (maximum > minimum) (maximum - minimum) / 255f else 1f

  def encode(vector: Array[Float]): Sq8Vector = {
    if (vector.length != dimensions) {
      throw new IllegalArgumentException(
        s"Vector has ${vector.length} dimensions but the quantizer was fitted on vectors with $dimensions dimensions."
      )
    }

    val values     = rotation.fold(vector)(_.rotate(vector))
    val code       = new Array[Byte](dimensions)
    var correction = 0d
    var i          = 0
    while (i < dimensions) {
      val value     = values(i)
      val offset    = value - minimum
      val step      = math.round(offset / scale).max(0).min(255)
      val quantized = scale * step
      code(i) = step.toByte
      correction += minimum * (value - minimum / 2) + (offset - quantized) * quantized
      i += 1
    }

    Sq8Vector(code, scale, correction.toFloat)
  }
}
