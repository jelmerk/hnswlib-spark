package com.github.jelmerk.spark.linalg.functions

import com.github.jelmerk.hnswlib.core.quantization.ScalarQuantizedDistances
import com.github.jelmerk.hnswlib.jdk17.Jdk17ScalarQuantizedDistances
import com.github.jelmerk.spark.annotation.Since
import com.github.jelmerk.spark.quantization.Sq8Vector

/** Distance functions for [[com.github.jelmerk.spark.quantization.Sq8Vector Sq8Vector]] codes. Both codes must come
  * from the same quantizer model.
  */
@Since("2.1.0")
object Sq8VectorDistanceFunctions {

  /** Approximates the euclidean distance between the vectors the codes were made from. */
  @Since("2.1.0")
  def euclideanDistance(u: Sq8Vector, v: Sq8Vector): Float =
    ScalarQuantizedDistances.euclideanDistance(u.code, v.code, u.scale)

  /** Approximates the euclidean distance between the vectors the codes were made from using the JDK 17 vector API. */
  @Since("2.1.0")
  def vectorApiEuclideanDistance(u: Sq8Vector, v: Sq8Vector): Float =
    Jdk17ScalarQuantizedDistances.euclideanDistance(u.code, v.code, u.scale)

  /** Approximates one minus the inner product of the vectors the codes were made from. */
  @Since("2.1.0")
  def innerProduct(u: Sq8Vector, v: Sq8Vector): Float =
    ScalarQuantizedDistances.innerProduct(u.code, u.correction, v.code, v.correction, u.scale)

  /** Approximates one minus the inner product of the vectors the codes were made from using the JDK 17 vector API. */
  @Since("2.1.0")
  def vectorApiInnerProduct(u: Sq8Vector, v: Sq8Vector): Float =
    Jdk17ScalarQuantizedDistances.innerProduct(u.code, u.correction, v.code, v.correction, u.scale)
}
