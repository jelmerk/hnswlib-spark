package com.github.jelmerk.spark.linalg.functions

import com.github.jelmerk.hnswlib.scala._
import com.github.jelmerk.spark.annotation.Since
import org.apache.spark.ml.linalg.DenseVector

/** Distance functions for dense Spark ML vectors. */
@Since("2.0.0")
object DenseVectorDistanceFunctions {

  /** Calculates the cosine distance.
    *
    * @param u
    *   Left vector.
    * @param v
    *   Right vector.
    *
    * @return
    *   Cosine distance between u and v.
    */
  @Since("2.0.0")
  def cosineDistance(u: DenseVector, v: DenseVector): Double =
    DoubleArrayDistanceFunctions.cosineDistance(u.values, v.values)

  /** Calculates the inner product.
    *
    * @param u
    *   Left vector.
    * @param v
    *   Right vector.
    *
    * @return
    *   Inner product between u and v.
    */
  @Since("2.0.0")
  def innerProduct(u: DenseVector, v: DenseVector): Double = doubleInnerProduct(u.values, v.values)

  /** Calculates the Bray Curtis distance.
    *
    * @param u
    *   Left vector.
    * @param v
    *   Right vector.
    *
    * @return
    *   Bray Curtis distance between u and v.
    */
  @Since("2.0.0")
  def brayCurtisDistance(u: DenseVector, v: DenseVector): Double =
    if (isZero(u.values) && isZero(v.values)) 0d
    else doubleBrayCurtisDistance(u.values, v.values)

  /** Calculates the canberra distance.
    *
    * @param u
    *   Left vector.
    * @param v
    *   Right vector.
    *
    * @return
    *   Canberra distance between u and v.
    */
  @Since("2.0.0")
  def canberraDistance(u: DenseVector, v: DenseVector): Double = doubleCanberraDistance(u.values, v.values)

  /** Calculates the correlation distance. A constant vector has distance 1 to every vector.
    *
    * @param u
    *   Left vector.
    * @param v
    *   Right vector.
    *
    * @return
    *   Correlation distance between u and v.
    */
  @Since("2.0.0")
  def correlationDistance(u: DenseVector, v: DenseVector): Double =
    DoubleArrayDistanceFunctions.correlationDistance(u.values, v.values)

  /** Calculates the euclidean distance.
    *
    * @param u
    *   Left vector.
    * @param v
    *   Right vector.
    *
    * @return
    *   Euclidean distance between u and v.
    */
  @Since("2.0.0")
  def euclideanDistance(u: DenseVector, v: DenseVector): Double = doubleEuclideanDistance(u.values, v.values)

  /** Calculates the manhattan distance.
    *
    * @param u
    *   Left vector.
    * @param v
    *   Right vector.
    *
    * @return
    *   Manhattan distance between u and v.
    */
  @Since("2.0.0")
  def manhattanDistance(u: DenseVector, v: DenseVector): Double = doubleManhattanDistance(u.values, v.values)

  @SuppressWarnings(Array("ComparingFloatingPointTypes"))
  private def isZero(values: Array[Double]): Boolean = values.forall(_ == 0d)

}
