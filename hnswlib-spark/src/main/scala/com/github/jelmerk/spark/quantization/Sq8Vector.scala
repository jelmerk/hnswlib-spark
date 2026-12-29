package com.github.jelmerk.spark.quantization

import com.github.jelmerk.hnswlib.core.Accountable
import com.github.jelmerk.hnswlib.core.util.RamUsage
import com.github.jelmerk.spark.annotation.Since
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
@Since("2.1.0")
final case class Sq8Vector(code: Array[Byte], scale: Float, correction: Float) extends Accountable {

  override def ramBytesUsed(): Long = Sq8Vector.ShallowSize + RamUsage.sizeOfArray(code.length, java.lang.Byte.BYTES)
}

@Since("2.1.0")
object Sq8Vector {

  private val ShallowSize = RamUsage.shallowSizeOfInstance(classOf[Sq8Vector])

  /** The Spark SQL type of a column of [[Sq8Vector]] values. */
  @Since("2.1.0")
  val dataType: StructType = StructType(
    Seq(
      StructField("code", BinaryType, nullable = true),
      StructField("scale", FloatType, nullable = false),
      StructField("correction", FloatType, nullable = false)
    )
  )

  /** Returns whether `other` is the Spark SQL type of [[Sq8Vector]], regardless of nullability. */
  @Since("2.1.0")
  def isDataType(other: DataType): Boolean = other match {
    case StructType(fields) =>
      fields.map(f => f.name -> f.dataType).toSeq == dataType.fields.map(f => f.name -> f.dataType).toSeq
    case _ => false
  }
}
