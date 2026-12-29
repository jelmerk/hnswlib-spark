package com.github.jelmerk.spark.knn.evaluation

import scala.reflect.runtime.universe._

import com.github.jelmerk.spark.annotation.Since
import org.apache.spark.ml.evaluation.Evaluator
import org.apache.spark.ml.param.{Param, ParamMap}
import org.apache.spark.ml.util.{DefaultParamsReadable, DefaultParamsWritable, Identifiable}
import org.apache.spark.sql.Dataset
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.{ArrayType, IntegerType, LongType, StringType, StructField, StructType}

/** Companion class for KnnSimilarityEvaluator. */
@Since("2.0.0")
object KnnSimilarityEvaluator extends DefaultParamsReadable[KnnSimilarityEvaluator]

/** Measures the recall of an approximate nearest neighbor search: the fraction of the exact nearest neighbors that the
  * approximate search found. Both columns hold the output of a knn model, an array of structs with a `neighbor` and a
  * `distance` field, typically from [[com.github.jelmerk.spark.knn.hnsw.HnswSimilarityModel HnswSimilarityModel]] and
  * [[com.github.jelmerk.spark.knn.bruteforce.BruteForceSimilarityModel BruteForceSimilarityModel]]. Computing the exact
  * neighbors is slow, so evaluate a small sample of queries.
  *
  * {{{
  * val evaluator = new KnnSimilarityEvaluator()
  *   .setApproximateNeighborsCol("approximate")
  *   .setExactNeighborsCol("exact")
  *
  * val recall = evaluator.evaluate(model.transform(queries))
  * }}}
  *
  * @see
  *   [[https://www.hnswlib-spark.org/docs/user_guide/evaluating_accuracy.html#measuring-recall Measuring recall]]
  * @param uid
  *   identifier
  */
@SuppressWarnings(Array("CollectionIndexOnNonIndexedSeq"))
@Since("2.0.0")
class KnnSimilarityEvaluator(override val uid: String) extends Evaluator with DefaultParamsWritable {

  @Since("2.0.0")
  def this() = this(Identifiable.randomUID("knn_eval"))

  /** Param for the column name for the approximate results. Default: "approximateNeighbors"
    *
    * @group param
    */
  @Since("2.0.0")
  final val approximateNeighborsCol =
    new Param[String](this, "approximateNeighborsCol", "column containing the approximate neighbors")

  /** @group getParam */
  @Since("2.0.0")
  final def getApproximateNeighborsCol: String = $(approximateNeighborsCol)

  /** @group setParam */
  @Since("2.0.0")
  final def setApproximateNeighborsCol(value: String): this.type = set(approximateNeighborsCol, value)

  /** Param for the column name for the exact results. Default: "exactNeighbors"
    *
    * @group param
    */
  @Since("2.0.0")
  final val exactNeighborsCol = new Param[String](this, "exactNeighborsCol", "column containing the exact neighbors")

  /** @group getParam */
  @Since("2.0.0")
  final def getExactNeighborsCol: String = $(exactNeighborsCol)

  /** @group setParam */
  @Since("2.0.0")
  final def setExactNeighborsCol(value: String): this.type = set(exactNeighborsCol, value)

  /** Returns the fraction of the exact neighbors that are among the approximate neighbors, over all rows. Returns 1
    * when there are no exact neighbors.
    *
    * @param dataset
    *   a dataset with the exact and the approximate neighbors of each query
    * @return
    *   the recall of the approximate results
    */
  override def evaluate(dataset: Dataset[_]): Double = {
    if (!dataset.columns.contains(getExactNeighborsCol))
      throw new IllegalArgumentException(s"Column $getExactNeighborsCol does not exist.")
    if (!dataset.columns.contains(getApproximateNeighborsCol))
      throw new IllegalArgumentException(s"Column $getApproximateNeighborsCol does not exist.")

    (dataset.schema(getExactNeighborsCol).dataType, dataset.schema(getApproximateNeighborsCol).dataType) match {
      case (
            ArrayType(
              StructType(Array(StructField("neighbor", IntegerType, _, _), StructField("distance", _, _, _))),
              _
            ),
            ArrayType(
              StructType(Array(StructField("neighbor", IntegerType, _, _), StructField("distance", _, _, _))),
              _
            )
          ) =>
        typedEvaluate[Int](dataset)

      case (
            ArrayType(StructType(Array(StructField("neighbor", LongType, _, _), StructField("distance", _, _, _))), _),
            ArrayType(StructType(Array(StructField("neighbor", LongType, _, _), StructField("distance", _, _, _))), _)
          ) =>
        typedEvaluate[Long](dataset)

      case (
            ArrayType(
              StructType(Array(StructField("neighbor", StringType, _, _), StructField("distance", _, _, _))),
              _
            ),
            ArrayType(StructType(Array(StructField("neighbor", StringType, _, _), StructField("distance", _, _, _))), _)
          ) =>
        typedEvaluate[String](dataset)

      case _ =>
        throw new IllegalArgumentException(
          s"Column $getExactNeighborsCol and or $getApproximateNeighborsCol is not of the correct type."
        )
    }
  }

  private def typedEvaluate[TId: TypeTag](dataset: Dataset[_]): Double = {
    import dataset.sparkSession.implicits._

    dataset
      .select(
        col(s"$getExactNeighborsCol.neighbor"),
        col(s"$getApproximateNeighborsCol.neighbor")
      )
      .as[(Seq[TId], Seq[TId])]
      .mapPartitions(it =>
        it.map { case (exactNeighbors, approximateNeighbors) =>
          exactNeighbors.toSet.intersect(approximateNeighbors.toSet).size -> exactNeighbors.size
        }
      )
      .toDF("numMatching", "numResults")
      .select(
        when(coalesce(sum($"numResults"), lit(0)) === 0, 1.0).otherwise(sum($"numMatching") / sum($"numResults"))
      )
      .as[Double]
      .collect()
      .head
  }

  override def copy(extra: ParamMap): Evaluator = this.defaultCopy(extra)

  override def isLargerBetter: Boolean = true

  setDefault(approximateNeighborsCol -> "approximateNeighbors", exactNeighborsCol -> "exactNeighbors")
}
