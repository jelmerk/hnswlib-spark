package com.github.jelmerk.spark.knn.hnsw

import java.io.InputStream
import java.net.InetSocketAddress

import scala.reflect.ClassTag
import scala.reflect.runtime.universe._

import com.github.jelmerk.hnswlib.scala.{DistanceFunction, Item, ObjectSerializer}
import com.github.jelmerk.hnswlib.scala.hnsw._
import com.github.jelmerk.index.IndexClientFactory
import com.github.jelmerk.registration.PartitionAndReplica
import com.github.jelmerk.spark.annotation.Since
import com.github.jelmerk.spark.knn._
import org.apache.spark.ml.param._
import org.apache.spark.ml.util._
import org.apache.spark.sql.SparkSession

private[hnsw] trait HnswIndexType extends IndexType {
  protected override type TIndex[TId, TVector, TItem <: Item[TId, TVector], TDistance] =
    HnswIndex[TId, TVector, TItem, TDistance]

  protected override implicit def indexClassTag[TId: ClassTag, TVector: ClassTag, TItem <: Item[
    TId,
    TVector
  ]: ClassTag, TDistance: ClassTag]: ClassTag[TIndex[TId, TVector, TItem, TDistance]] =
    ClassTag(classOf[TIndex[TId, TVector, TItem, TDistance]])

}

private[hnsw] trait HnswIndexLoader extends IndexLoader with HnswIndexType {
  protected override def loadIndex[TId, TVector, TItem <: Item[TId, TVector] with Product, TDistance](
      inputStream: InputStream,
      minCapacity: Int
  ): HnswIndex[TId, TVector, TItem, TDistance] = {
    val index = HnswIndex.loadFromInputStream[TId, TVector, TItem, TDistance](inputStream)
    index.resize(index.maxItemCount + minCapacity)
    index
  }
}

private[hnsw] trait HnswModelCreator extends ModelCreator[HnswSimilarityModel] {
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
  ): HnswSimilarityModel =
    new HnswSimilarityModelImpl[TId, TVector, TItem, TDistance](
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

private[hnsw] trait HnswParams extends KnnAlgorithmParams with HnswModelParams {

  /** Param for the length of the list of nearest items while searching (> 0). Higher values find more of the true
    * nearest neighbors, but search slower. Default: 200
    *
    * @group param
    */
  @Since("2.0.0")
  final val ef = new IntParam(
    this,
    "ef",
    "size of the dynamic list for the nearest neighbors (used during the search)",
    ParamValidators.gt(0)
  )

  /** @group getParam */
  @Since("2.0.0")
  final def getEf: Int = $(ef)

  /** Param for the maximum number of links of an item, `2 * m` in the bottom layer (> 0). Higher values find more of
    * the true nearest neighbors, but use more memory and take longer to build. Cannot be changed when adding items to
    * an initial model. Default: 16
    *
    * @group param
    */
  @Since("2.0.0")
  final val m = new IntParam(
    this,
    "m",
    "number of bi-directional links created for every new element during construction",
    ParamValidators.gt(0)
  )

  /** @group getParam */
  @Since("2.0.0")
  final def getM: Int = $(m)

  /** Param for the length of the list of nearest items while building (> 0). Higher values build a better graph, but
    * take longer to build. Cannot be changed when adding items to an initial model. Default: 200
    *
    * @group param
    */
  @Since("2.0.0")
  final val efConstruction = new IntParam(
    this,
    "efConstruction",
    "has the same meaning as ef, but controls the index time / index precision",
    ParamValidators.gt(0)
  )

  /** @group getParam */
  @Since("2.0.0")
  final def getEfConstruction: Int = $(efConstruction)

  setDefault(m -> 16, efConstruction -> 200, ef -> 200)
}

/** Common params for Hnsw and HnswModel. */
private[hnsw] trait HnswModelParams extends KnnModelParams

/** Companion class for HnswSimilarityModel. */
@Since("2.0.0")
object HnswSimilarityModel extends MLReadable[HnswSimilarityModel] {

  private[hnsw] class HnswModelReader
      extends KnnModelReader[HnswSimilarityModel]
      with HnswIndexLoader
      with HnswModelCreator

  override def read: MLReader[HnswSimilarityModel] = new HnswModelReader

}

/** Model fitted by [[HnswSimilarity]]. Its `transform` adds a column, set with `predictionCol`, holding the `k` nearest
  * items of each query as an array of structs with a `neighbor` and a `distance` field, nearest first.
  *
  * The partitions of the index are served by long running Spark tasks that each occupy `numThreads` cores until the
  * model is closed. Call `close` when the model is no longer needed.
  */
@Since("2.0.0")
abstract class HnswSimilarityModel extends KnnModelBase[HnswSimilarityModel] with HnswModelParams with MLWritable

private[knn] class HnswSimilarityModelImpl[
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
    extends HnswSimilarityModel
    with KnnModelOps[HnswSimilarityModel, TId, TVector, TItem, TDistance, HnswIndex[TId, TVector, TItem, TDistance]] {

  override def copy(extra: ParamMap): HnswSimilarityModel = {
    val copied = new HnswSimilarityModelImpl[TId, TVector, TItem, TDistance](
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

  override def write: MLWriter =
    new KnnModelWriter[HnswSimilarityModel, TId, TVector, TItem, TDistance, HnswIndex[TId, TVector, TItem, TDistance]](
      this
    )

  override protected def loadIndex(in: InputStream): HnswIndex[TId, TVector, TItem, TDistance] =
    HnswIndex.loadFromInputStream[TId, TVector, TItem, TDistance](in)

}

@Since("2.0.0")
object HnswSimilarity extends DefaultParamsReadable[HnswSimilarity]

/** Approximate nearest neighbor search with the Hierarchical Navigable Small World (HNSW) algorithm, proposed by Malkov
  * and Yashunin in
  * [[https://arxiv.org/abs/1603.09320 Efficient and robust approximate nearest neighbor search using Hierarchical Navigable Small World graphs]].
  *
  * Fitting splits the items over `numPartitions` partitions and builds an hnsw index for each of them. The items need
  * an identifier column, set with `identifierCol`, and a vector column, set with `featuresCol`. The vectors can be
  * Spark ML vectors, float arrays, double arrays or quantized vectors. `m`, `efConstruction` and `ef` trade the
  * accuracy of the search for memory, build time and query time.
  *
  * {{{
  * val similarity = new HnswSimilarity()
  *   .setIdentifierCol("id")
  *   .setFeaturesCol("features")
  *   .setNumPartitions(2)
  *   .setNumThreads(2)
  *   .setK(10)
  *
  * val model = similarity.fit(items)
  * try model.transform(queries).show()
  * finally model.close()
  * }}}
  *
  * @see
  *   [[https://www.hnswlib-spark.org/docs/user_guide/indexing_and_querying.html Indexing and querying]]
  * @see
  *   [[https://www.hnswlib-spark.org/docs/user_guide/tuning.html Tuning]]
  * @param uid
  *   identifier
  */
@Since("2.0.0")
class HnswSimilarity(override val uid: String)
    extends KnnAlgorithm[HnswSimilarityModel](uid)
    with HnswParams
    with HnswIndexLoader
    with HnswModelCreator {

  @Since("2.0.0")
  def this() = this(Identifiable.randomUID("hnsw"))

  /** @group setParam */
  @Since("2.0.0")
  def setM(value: Int): this.type = set(m, value)

  /** @group setParam */
  @Since("2.0.0")
  def setEf(value: Int): this.type = set(ef, value)

  /** @group setParam */
  @Since("2.0.0")
  def setEfConstruction(value: Int): this.type = set(efConstruction, value)

  override protected def createIndex[TId, TVector, TItem <: Item[TId, TVector] with Product, TDistance](
      dimensions: Int,
      maxItemCount: Int,
      distanceFunction: DistanceFunction[TVector, TDistance]
  )(implicit
      distanceOrdering: Ordering[TDistance],
      idSerializer: ObjectSerializer[TId],
      itemSerializer: ObjectSerializer[TItem]
  ): HnswIndex[TId, TVector, TItem, TDistance] =
    HnswIndex[TId, TVector, TItem, TDistance](
      dimensions,
      distanceFunction,
      maxItemCount,
      getM,
      getEf,
      getEfConstruction,
      removeEnabled = true,
      idSerializer,
      itemSerializer
    )

  override protected def prepareInitialIndex[TId, TVector, TItem <: Item[TId, TVector] with Product, TDistance](
      index: HnswIndex[TId, TVector, TItem, TDistance],
      items: Seq[TItem]
  ): HnswIndex[TId, TVector, TItem, TDistance] = {
    if (isSet(m) && index.m != getM) {
      throw new IllegalArgumentException(s"The initial model was built with m ${index.m}, so m cannot be set to $getM.")
    }

    if (isSet(efConstruction) && index.efConstruction != getEfConstruction) {
      throw new IllegalArgumentException(
        s"The initial model was built with efConstruction ${index.efConstruction}, " +
          s"so efConstruction cannot be set to $getEfConstruction."
      )
    }

    if (!index.removeEnabled && items.exists(item => index.contains(item.id))) {
      throw new IllegalArgumentException(
        "The initial model cannot update items because it was saved by an older version, and some items are already in it."
      )
    }

    if (isSet(ef)) {
      index.ef = getEf
    }

    index
  }

  override protected def emptyIndex[TId, TVector, TItem <: Item[TId, TVector] with Product, TDistance]
      : HnswIndex[TId, TVector, TItem, TDistance] =
    HnswIndex.empty[TId, TVector, TItem, TDistance]

  override def copy(extra: ParamMap): HnswSimilarity = defaultCopy(extra)
}
