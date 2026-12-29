package com.github.jelmerk.spark.linalg

import com.github.jelmerk.hnswlib.util.VectorUtils
import com.github.jelmerk.spark.annotation.Since
import org.apache.spark.internal.Logging
import org.apache.spark.ml.Transformer
import org.apache.spark.ml.linalg.{DenseVector, SparseVector, Vector}
import org.apache.spark.ml.linalg.SQLDataTypes._
import org.apache.spark.ml.param.ParamMap
import org.apache.spark.ml.param.shared.{HasInputCol, HasOutputCol}
import org.apache.spark.ml.util.{DefaultParamsReadable, DefaultParamsWritable, Identifiable}
import org.apache.spark.sql.{DataFrame, Dataset}
import org.apache.spark.sql.expressions.UserDefinedFunction
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

/** Companion class for Normalizer. */
@Since("2.0.0")
object Normalizer extends DefaultParamsReadable[Normalizer]

/** Scales vectors to unit length (L2 norm). The output column has the type of the input column, which can be a Spark ML
  * vector, a float array or a double array. Zero vectors are left unchanged.
  *
  * Searching normalized vectors by `inner-product` finds the same nearest items as `cosine`, and can be faster.
  * Normalize the queries with the same transformer as the items.
  *
  * {{{
  * val normalizer = new Normalizer()
  *   .setInputCol("features")
  *   .setOutputCol("normalizedFeatures")
  *
  * normalizer.transform(items)
  * }}}
  *
  * @see
  *   [[https://www.hnswlib-spark.org/docs/user_guide/indexing_and_querying.html#cosine-distance-and-inner-product Cosine distance and inner product]]
  * @param uid
  *   identifier
  */
@SuppressWarnings(Array("CollectionIndexOnNonIndexedSeq"))
@Since("2.0.0")
class Normalizer(override val uid: String)
    extends Transformer
    with HasInputCol
    with HasOutputCol
    with Logging
    with DefaultParamsWritable {

  @Since("2.0.0")
  def this() = this(Identifiable.randomUID("norm"))

  /** @group setParam */
  @Since("2.0.0")
  def setInputCol(value: String): this.type = set(inputCol, value)

  /** @group setParam */
  @Since("2.0.0")
  def setOutputCol(value: String): this.type = set(outputCol, value)

  override def transform(dataset: Dataset[_]): DataFrame = dataset.schema(getInputCol).dataType match {
    case VectorType               => dataset.withColumn(getOutputCol, normalizeVector(col(getInputCol)))
    case ArrayType(FloatType, _)  => dataset.withColumn(getOutputCol, normalizeFloatArray(col(getInputCol)))
    case ArrayType(DoubleType, _) => dataset.withColumn(getOutputCol, normalizeDoubleArray(col(getInputCol)))
    case _                        => throw invalidInputType
  }

  override def copy(extra: ParamMap): Transformer = defaultCopy(extra)

  // noinspection DuplicatedCode
  override def transformSchema(schema: StructType): StructType = {
    if (schema.fieldNames.contains(getOutputCol)) {
      throw new IllegalArgumentException(s"Output column $getOutputCol already exists.")
    }

    if (!schema.fieldNames.contains(getInputCol)) {
      throw new IllegalArgumentException(s"Input column $getInputCol does not exist.")
    }

    val inputColumnSchema = schema(getInputCol)

    val inputColHasValidDataType = inputColumnSchema.dataType match {
      case VectorType               => true
      case ArrayType(FloatType, _)  => true
      case ArrayType(DoubleType, _) => true
      case _                        => false
    }

    if (!inputColHasValidDataType) {
      throw invalidInputType
    }

    schema
      .add(getOutputCol, inputColumnSchema.dataType, inputColumnSchema.nullable)
  }

  private def invalidInputType: IllegalArgumentException =
    new IllegalArgumentException(s"Input column $getInputCol must be a float array, double array or vector.")

  private def magnitude(vector: Vector): Double = {
    val values = vector match {
      case v: SparseVector => v.values
      case v: DenseVector  => v.values
    }
    Math.sqrt(values.map(v => v * v).sum)
  }

  private val normalizeFloatArray: UserDefinedFunction = udf { value: Seq[Float] =>
    val array = value.toArray
    if (VectorUtils.magnitude(array) == 0) array else VectorUtils.normalize(array)
  }

  private val normalizeDoubleArray: UserDefinedFunction = udf { value: Seq[Double] =>
    val array = value.toArray
    if (VectorUtils.magnitude(array) == 0) array else VectorUtils.normalize(array)
  }

  private val normalizeVector: UserDefinedFunction = udf[Vector, Vector] { value =>
    val norm = magnitude(value)

    if (norm == 0) value
    else {
      val normFactor = 1 / norm
      value match {
        case v: SparseVector => new SparseVector(v.size, v.indices, v.values.map(_ * normFactor))
        case v: DenseVector  => new DenseVector(v.values.map(_ * normFactor))
      }
    }
  }

}
