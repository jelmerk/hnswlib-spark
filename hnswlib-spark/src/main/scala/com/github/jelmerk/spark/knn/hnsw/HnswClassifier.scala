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

private[hnsw] trait HnswClassificationModelCreator extends ModelCreator[HnswClassificationModel] {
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
  ): HnswClassificationModel =
    new HnswClassificationModelImpl[TId, TVector, TItem, TDistance](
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

/** Companion class for HnswClassificationModel. */
object HnswClassificationModel extends MLReadable[HnswClassificationModel] {

  private[hnsw] class HnswClassificationModelReader
      extends KnnModelReader[HnswClassificationModel]
      with HnswIndexLoader
      with HnswClassificationModelCreator

  override def read: MLReader[HnswClassificationModel] = new HnswClassificationModelReader
}

/** Model produced by `HnswClassifier`. */
abstract class HnswClassificationModel
    extends KnnClassificationModel[HnswClassificationModel]
    with HnswModelParams
    with MLWritable

private[knn] class HnswClassificationModelImpl[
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
    extends HnswClassificationModel
    with KnnModelOps[
      HnswClassificationModel,
      TId,
      TVector,
      TItem,
      TDistance,
      HnswIndex[TId, TVector, TItem, TDistance]
    ] {

  override def copy(extra: ParamMap): HnswClassificationModel = {
    val copied = new HnswClassificationModelImpl[TId, TVector, TItem, TDistance](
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
    HnswClassificationModel,
    TId,
    TVector,
    TItem,
    TDistance,
    HnswIndex[TId, TVector, TItem, TDistance]
  ](this)

  override protected def loadIndex(in: InputStream): HnswIndex[TId, TVector, TItem, TDistance] =
    HnswIndex.loadFromInputStream[TId, TVector, TItem, TDistance](in)

  override protected def resultMapper: ResultMapper[TId, TDistance] = classificationResultMapper[TId, TDistance]
}

object HnswClassifier extends DefaultParamsReadable[HnswClassifier]

/** Classifies items by a vote of their nearest neighbors, found with the approximative hnsw algorithm.
  *
  * @param uid
  *   identifier
  */
class HnswClassifier(override val uid: String)
    extends KnnClassifier[HnswClassificationModel](uid)
    with HnswIndexCreator
    with HnswIndexLoader
    with HnswClassificationModelCreator {

  def this() = this(Identifiable.randomUID("hnsw_classifier"))

  override def copy(extra: ParamMap): HnswClassifier = defaultCopy(extra)
}
