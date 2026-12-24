package com.github.jelmerk.spark.quantization

import org.apache.spark.sql.types.{BinaryType, DataType, FloatType, StructField, StructType}

/** A vector quantized to one byte per dimension by [[ScalarQuantizerModel]].
  *
  * @param code
  *   one unsigned byte per dimension
  * @param scale
  *   width of one quantization step
  * @param correction
  *   per-vector term of the inner product between two codes
  */
final case class Sq8Vector(code: Array[Byte], scale: Float, correction: Float)

object Sq8Vector {

  /** The Spark SQL type of a column of [[Sq8Vector]] values. */
  val dataType: StructType = StructType(
    Seq(
      StructField("code", BinaryType, nullable = true),
      StructField("scale", FloatType, nullable = false),
      StructField("correction", FloatType, nullable = false)
    )
  )

  /** Returns whether `other` is the Spark SQL type of [[Sq8Vector]], regardless of nullability. */
  def isDataType(other: DataType): Boolean = other match {
    case StructType(fields) =>
      fields.map(f => f.name -> f.dataType).toSeq == dataType.fields.map(f => f.name -> f.dataType).toSeq
    case _ => false
  }
}
