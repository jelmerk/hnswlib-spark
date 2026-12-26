package com.github.jelmerk.spark.knn.bruteforce

import java.io.InputStream
import java.net.InetSocketAddress

import scala.reflect.runtime.universe._

import com.github.jelmerk.hnswlib.scala.Item
import com.github.jelmerk.hnswlib.scala.bruteforce.BruteForceIndex
import com.github.jelmerk.index.{IndexClientFactory, ResultMapper}
import com.github.jelmerk.registration.PartitionAndReplica
import com.github.jelmerk.spark.knn._
import org.apache.spark.ml.param.ParamMap
import org.apache.spark.ml.util._
import org.apache.spark.sql.SparkSession

private[bruteforce] trait BruteForceRegressionModelCreator extends ModelCreator[BruteForceRegressionModel] {
  @SuppressWarnings(Array("MaxParameters"))
  protected def createModel[
      TId: TypeTag,
      TVector: TypeTag,
      TItem <: Item[TId, TVector] with Product: TypeTag,
      TDistance: TypeTag
  ](
      uid: String,
      numPartitions: Int,
      numReplicas: Int,
      numThreads: Int,
      sparkSession: SparkSession,
      indices: Map[PartitionAndReplica, InetSocketAddress],
      clientFactory: IndexClientFactory[TId, TVector, TDistance],
      servingJob: ServingJob
  ): BruteForceRegressionModel =
    new BruteForceRegressionModelImpl[TId, TVector, TItem, TDistance](
      uid,
      numPartitions,
      numReplicas,
      numThreads,
      sparkSession,
      indices,
      clientFactory,
      servingJob
    )
}

/** Companion class for BruteForceRegressionModel. */
object BruteForceRegressionModel extends MLReadable[BruteForceRegressionModel] {

  private[bruteforce] class BruteForceRegressionModelReader
      extends KnnModelReader[BruteForceRegressionModel]
      with BruteForceIndexLoader
      with BruteForceRegressionModelCreator

  override def read: MLReader[BruteForceRegressionModel] = new BruteForceRegressionModelReader
}

/** Model produced by `BruteForceRegressor`. */
abstract class BruteForceRegressionModel
    extends KnnRegressionModel[BruteForceRegressionModel]
    with KnnModelParams
    with MLWritable

private[knn] class BruteForceRegressionModelImpl[
    TId,
    TVector,
    TItem <: Item[TId, TVector] with Product,
    TDistance
](
    override val uid: String,
    val numPartitions: Int,
    val numReplicas: Int,
    val numThreads: Int,
    val sparkSession: SparkSession,
    val indexAddresses: Map[PartitionAndReplica, InetSocketAddress],
    val clientFactory: IndexClientFactory[TId, TVector, TDistance],
    val servingJob: ServingJob
)(implicit val idTypeTag: TypeTag[TId], val vectorTypeTag: TypeTag[TVector])
    extends BruteForceRegressionModel
    with KnnModelOps[
      BruteForceRegressionModel,
      TId,
      TVector,
      TItem,
      TDistance,
      BruteForceIndex[TId, TVector, TItem, TDistance]
    ] {

  override def copy(extra: ParamMap): BruteForceRegressionModel = {
    val copied = new BruteForceRegressionModelImpl[TId, TVector, TItem, TDistance](
      uid,
      numPartitions,
      numReplicas,
      numThreads,
      sparkSession,
      indexAddresses,
      clientFactory,
      servingJob
    )
    copyValues(copied, extra).setParent(parent)
  }

  override def write: MLWriter = new KnnModelWriter[
    BruteForceRegressionModel,
    TId,
    TVector,
    TItem,
    TDistance,
    BruteForceIndex[TId, TVector, TItem, TDistance]
  ](this)

  override protected def loadIndex(in: InputStream): BruteForceIndex[TId, TVector, TItem, TDistance] =
    BruteForceIndex.loadFromInputStream[TId, TVector, TItem, TDistance](in)

  override protected def resultMapper: ResultMapper[TId, TDistance] = regressionResultMapper[TId, TDistance]
}

object BruteForceRegressor extends DefaultParamsReadable[BruteForceRegressor]

/** Predicts a value for items from the labels of their nearest neighbors, found by comparing them to every item.
  *
  * @param uid
  *   identifier
  */
class BruteForceRegressor(override val uid: String)
    extends KnnRegressor[BruteForceRegressionModel](uid)
    with BruteForceIndexCreator
    with BruteForceIndexLoader
    with BruteForceRegressionModelCreator {

  def this() = this(Identifiable.randomUID("brute_force_regressor"))

  override def copy(extra: ParamMap): BruteForceRegressor = defaultCopy(extra)
}
