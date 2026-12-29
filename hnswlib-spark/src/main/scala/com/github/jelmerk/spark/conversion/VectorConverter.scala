package com.github.jelmerk.spark.conversion

import com.github.jelmerk.spark.annotation.Since
import org.apache.spark.internal.Logging
import org.apache.spark.ml.Transformer
import org.apache.spark.ml.linalg.{Vector, Vectors}
import org.apache.spark.ml.linalg.SQLDataTypes._
import org.apache.spark.ml.param.{Param, ParamMap, ParamValidators}
import org.apache.spark.ml.param.shared.{HasInputCol, HasOutputCol}
import org.apache.spark.ml.util.{DefaultParamsReadable, DefaultParamsWritable, Identifiable}
import org.apache.spark.sql.{DataFrame, Dataset}
import org.apache.spark.sql.expressions.UserDefinedFunction
import org.apache.spark.sql.functions.{col, udf}
import org.apache.spark.sql.types.{ArrayType, DataType, DoubleType, FloatType, StructType}

/** Companion class for VectorConverter. */
@Since("2.0.0")
object VectorConverter extends DefaultParamsReadable[VectorConverter]

/** The values of `outputType`. */
private[conversion] object OutputTypes {
  val FloatArray  = "array<float>"
  val DoubleArray = "array<double>"
  val Vector      = "vector"
}

private[conversion] trait VectorConverterParams extends HasInputCol with HasOutputCol {

  /** Param for the type of vector to produce. One of "array<float>", "array<double>" or "vector". Default:
    * "array<float>"
    *
    * @group param
    */
  @Since("2.0.0")
  final val outputType: Param[String] = new Param[String](
    this,
    "outputType",
    "type of vector to produce",
    ParamValidators.inArray(Array(OutputTypes.FloatArray, OutputTypes.DoubleArray, OutputTypes.Vector))
  )

  /** @group getParam */
  @Since("2.0.0")
  final def getOutputType: String = $(outputType)

  setDefault(outputType -> OutputTypes.FloatArray)
}

/** Converts vectors between Spark ML vectors, float arrays and double arrays. Float arrays take half the memory of
  * double arrays, and are the only type that can be compared with the JDK vector API. Converting a sparse vector to an
  * array makes it dense.
  *
  * {{{
  * val converter = new VectorConverter()
  *   .setInputCol("featuresAsMlLibVector")
  *   .setOutputCol("features")
  *   .setOutputType("array<float>")
  *
  * converter.transform(items)
  * }}}
  *
  * @see
  *   [[https://www.hnswlib-spark.org/docs/user_guide/reducing_memory.html#storing-floats Storing floats]]
  * @param uid
  *   identifier
  */
@SuppressWarnings(Array("CollectionIndexOnNonIndexedSeq"))
@Since("2.0.0")
class VectorConverter(override val uid: String)
    extends Transformer
    with VectorConverterParams
    with Logging
    with DefaultParamsWritable {

  @Since("2.0.0")
  def this() = this(Identifiable.randomUID("conv"))

  /** @group setParam */
  @Since("2.0.0")
  def setInputCol(value: String): this.type = set(inputCol, value)

  /** @group setParam */
  @Since("2.0.0")
  def setOutputCol(value: String): this.type = set(outputCol, value)

  /** @group setParam */
  @Since("2.0.0")
  def setOutputType(value: String): this.type = set(outputType, value)

  override def transform(dataset: Dataset[_]): DataFrame = {

    dataset.withColumn(
      getOutputCol,
      (dataset.schema(getInputCol).dataType, getOutputType) match {
        case (ArrayType(FloatType, _), OutputTypes.FloatArray)  => col(getInputCol)
        case (ArrayType(FloatType, _), OutputTypes.DoubleArray) => floatArrayToDoubleArray(col(getInputCol))
        case (ArrayType(FloatType, _), OutputTypes.Vector)      => floatArrayToVector(col(getInputCol))

        case (ArrayType(DoubleType, _), OutputTypes.FloatArray)  => doubleArrayToFloatArray(col(getInputCol))
        case (ArrayType(DoubleType, _), OutputTypes.DoubleArray) => col(getInputCol)
        case (ArrayType(DoubleType, _), OutputTypes.Vector)      => doubleArrayToVector(col(getInputCol))

        case (VectorType, OutputTypes.FloatArray)  => vectorToFloatArray(col(getInputCol))
        case (VectorType, OutputTypes.DoubleArray) => vectorToDoubleArray(col(getInputCol))
        case (VectorType, OutputTypes.Vector)      => col(getInputCol)

        case _ => throw new IllegalArgumentException("Cannot convert vector")
      }
    )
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
      throw new IllegalArgumentException(s"Input column $getInputCol must be a float array, double array or vector.")
    }

    val outputType: DataType = getOutputType match {
      case OutputTypes.DoubleArray => ArrayType(DoubleType)
      case OutputTypes.FloatArray  => ArrayType(FloatType)
      case OutputTypes.Vector      => VectorType
    }

    schema
      .add(getOutputCol, outputType, inputColumnSchema.nullable)
  }

  private val vectorToFloatArray: UserDefinedFunction = udf { vector: Vector => vector.toArray.map(_.toFloat) }

  private val doubleArrayToFloatArray: UserDefinedFunction = udf { vector: Seq[Double] => vector.map(_.toFloat) }

  private val floatArrayToDoubleArray: UserDefinedFunction = udf { vector: Seq[Float] =>
    vector.toArray.map(_.toDouble)
  }

  private val vectorToDoubleArray: UserDefinedFunction = udf { vector: Vector => vector.toArray }

  private val floatArrayToVector: UserDefinedFunction = udf { vector: Seq[Float] =>
    Vectors.dense(vector.map(_.toDouble).toArray)
  }

  private val doubleArrayToVector: UserDefinedFunction = udf { vector: Seq[Double] => Vectors.dense(vector.toArray) }

}
