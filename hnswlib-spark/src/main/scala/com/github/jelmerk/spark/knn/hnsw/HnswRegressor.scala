package com.github.jelmerk.spark.knn.hnsw

import java.io.InputStream
import java.net.InetSocketAddress

import scala.reflect.runtime.universe._

import com.github.jelmerk.hnswlib.scala.Item
import com.github.jelmerk.hnswlib.scala.hnsw.HnswIndex
import com.github.jelmerk.index.{IndexClientFactory, ResultMapper}
import com.github.jelmerk.registration.PartitionAndReplica
import com.github.jelmerk.spark.knn._
import org.apache.spark.ml.param.ParamMap
import org.apache.spark.ml.util._
import org.apache.spark.sql.SparkSession

private[hnsw] trait HnswRegressionModelCreator extends ModelCreator[HnswRegressionModel] {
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
  ): HnswRegressionModel =
    new HnswRegressionModelImpl[TId, TVector, TItem, TDistance](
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

/** Companion class for HnswRegressionModel. */
object HnswRegressionModel extends MLReadable[HnswRegressionModel] {

  private[hnsw] class HnswRegressionModelReader
      extends KnnModelReader[HnswRegressionModel]
      with HnswIndexLoader
      with HnswRegressionModelCreator

  override def read: MLReader[HnswRegressionModel] = new HnswRegressionModelReader
}

/** Model produced by `HnswRegressor`. */
abstract class HnswRegressionModel extends KnnRegressionModel[HnswRegressionModel] with HnswModelParams with MLWritable

private[knn] class HnswRegressionModelImpl[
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
    extends HnswRegressionModel
    with KnnModelOps[
      HnswRegressionModel,
      TId,
      TVector,
      TItem,
      TDistance,
      HnswIndex[TId, TVector, TItem, TDistance]
    ] {

  override def copy(extra: ParamMap): HnswRegressionModel = {
    val copied = new HnswRegressionModelImpl[TId, TVector, TItem, TDistance](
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
    HnswRegressionModel,
    TId,
    TVector,
    TItem,
    TDistance,
    HnswIndex[TId, TVector, TItem, TDistance]
  ](this)

  override protected def loadIndex(in: InputStream): HnswIndex[TId, TVector, TItem, TDistance] =
    HnswIndex.loadFromInputStream[TId, TVector, TItem, TDistance](in)

  override protected def resultMapper: ResultMapper[TId, TDistance] = regressionResultMapper[TId, TDistance]
}

object HnswRegressor extends DefaultParamsReadable[HnswRegressor]

/** Predicts a value for items from the labels of their nearest neighbors, found with the approximative hnsw algorithm.
  *
  * @param uid
  *   identifier
  */
class HnswRegressor(override val uid: String)
    extends KnnRegressor[HnswRegressionModel](uid)
    with HnswIndexCreator
    with HnswIndexLoader
    with HnswRegressionModelCreator {

  def this() = this(Identifiable.randomUID("hnsw_regressor"))

  override def copy(extra: ParamMap): HnswRegressor = defaultCopy(extra)
}
