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

private[bruteforce] trait BruteForceClassificationModelCreator extends ModelCreator[BruteForceClassificationModel] {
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
  ): BruteForceClassificationModel =
    new BruteForceClassificationModelImpl[TId, TVector, TItem, TDistance](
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

/** Companion class for BruteForceClassificationModel. */
object BruteForceClassificationModel extends MLReadable[BruteForceClassificationModel] {

  private[bruteforce] class BruteForceClassificationModelReader
      extends KnnModelReader[BruteForceClassificationModel]
      with BruteForceIndexLoader
      with BruteForceClassificationModelCreator

  override def read: MLReader[BruteForceClassificationModel] = new BruteForceClassificationModelReader
}

/** Model produced by `BruteForceClassifier`. */
abstract class BruteForceClassificationModel
    extends KnnClassificationModel[BruteForceClassificationModel]
    with KnnModelParams
    with MLWritable

private[knn] class BruteForceClassificationModelImpl[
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
    extends BruteForceClassificationModel
    with KnnModelOps[
      BruteForceClassificationModel,
      TId,
      TVector,
      TItem,
      TDistance,
      BruteForceIndex[TId, TVector, TItem, TDistance]
    ] {

  override def copy(extra: ParamMap): BruteForceClassificationModel = {
    val copied = new BruteForceClassificationModelImpl[TId, TVector, TItem, TDistance](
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
    BruteForceClassificationModel,
    TId,
    TVector,
    TItem,
    TDistance,
    BruteForceIndex[TId, TVector, TItem, TDistance]
  ](this)

  override protected def loadIndex(in: InputStream): BruteForceIndex[TId, TVector, TItem, TDistance] =
    BruteForceIndex.loadFromInputStream[TId, TVector, TItem, TDistance](in)

  override protected def resultMapper: ResultMapper[TId, TDistance] = classificationResultMapper[TId, TDistance]
}

object BruteForceClassifier extends DefaultParamsReadable[BruteForceClassifier]

/** Classifies items by a vote of their nearest neighbors, found by comparing them to every item.
  *
  * @param uid
  *   identifier
  */
class BruteForceClassifier(override val uid: String)
    extends KnnClassifier[BruteForceClassificationModel](uid)
    with BruteForceIndexCreator
    with BruteForceIndexLoader
    with BruteForceClassificationModelCreator {

  def this() = this(Identifiable.randomUID("brute_force_classifier"))

  override def copy(extra: ParamMap): BruteForceClassifier = defaultCopy(extra)
}
