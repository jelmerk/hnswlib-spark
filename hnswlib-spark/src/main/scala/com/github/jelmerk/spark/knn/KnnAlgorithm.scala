package com.github.jelmerk.spark.knn

import java.io.InputStream
import java.lang.ref.{PhantomReference, ReferenceQueue}
import java.net.{InetAddress, InetSocketAddress}
import java.nio.charset.StandardCharsets
import java.util.concurrent.{ConcurrentHashMap, TimeUnit}
import java.util.concurrent.atomic.AtomicInteger

import scala.concurrent.{Await, Future}
import scala.concurrent.duration.{Duration, DurationInt, FiniteDuration}
import scala.language.higherKinds
import scala.reflect.ClassTag
import scala.reflect.runtime.universe._
import scala.util.{Failure, Success}
import scala.util.control.NonFatal

import com.github.jelmerk.auth.{BearerToken, TlsCertificate, TransportSecurity}
import com.github.jelmerk.hnswlib.scala._
import com.github.jelmerk.index.{
  IndexClientFactory,
  IndexServerFactory,
  LabelStore,
  ResultMapper,
  SimilarityResultMapper
}
import com.github.jelmerk.registration.{PartitionAndReplica, RegistrationServerFactory}
import com.github.jelmerk.registration.RegistrationClient
import com.github.jelmerk.spark.quantization.{QuantizerMetadata, Sq8Vector}
import com.github.jelmerk.spark.util.{IndexFiles, SerializableConfiguration}
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.spark.{HashPartitioner, Partitioner, SparkContext, SparkEnv, TaskContext}
import org.apache.spark.internal.Logging
import org.apache.spark.ml.{Estimator, Model}
import org.apache.spark.ml.linalg.SQLDataTypes.VectorType
import org.apache.spark.ml.linalg.Vector
import org.apache.spark.ml.param._
import org.apache.spark.ml.param.shared.{HasFeaturesCol, HasPredictionCol}
import org.apache.spark.ml.util.{DefaultParamsWritable, MLReader, MLWriter}
import org.apache.spark.rdd.RDD
import org.apache.spark.resource.{ResourceProfileBuilder, TaskResourceRequests}
import org.apache.spark.scheduler.{SparkListener, SparkListenerJobStart, SparkListenerTaskEnd, SparkListenerTaskStart}
import org.apache.spark.sql._
import org.apache.spark.sql.catalyst.ScalaReflection
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.json4s._
import org.json4s.jackson.Serialization.{read, write}

private[knn] final case class ModelMetaData(
    `class`: String,
    timestamp: Long,
    sparkVersion: String,
    uid: String,
    identifierType: String,
    vectorType: String,
    numPartitions: Int,
    numReplicas: Int,
    numThreads: Int,
    paramMap: ModelParameters
)

private[knn] object ModelMetaData {
  private implicit val format: Formats = DefaultFormats.withLong

  def load(path: String, spark: SparkSession): ModelMetaData =
    read[ModelMetaData](spark.read.text(new Path(path, "metadata").toString).first().getString(0))
}

private final case class ModelParameters(
    featuresCol: String,
    predictionCol: String,
    k: Int,
    queryPartitionsCol: Option[String],
    partitionedByColumn: Option[Boolean],
    distanceFunction: Option[String],
    quantizerFingerprint: Option[String] = None,
    hasLabels: Option[Boolean] = None,
    otherParams: Option[Map[String, String]] = None
)

/** Columns holding the label and instance weight that the index servers keep for every item.
  *
  * @param weight
  *   the weight column, every item has weight 1 when unset
  */
private[knn] final case class LabelColumns(label: String, weight: Option[String])

private[knn] trait IndexType {

  /** Type of index. */
  protected type TIndex[TId, TVector, TItem <: Item[TId, TVector], TDistance] <: Index[TId, TVector, TItem, TDistance]

  /** ClassTag of index type. */
  protected implicit def indexClassTag[TId: ClassTag, TVector: ClassTag, TItem <: Item[
    TId,
    TVector
  ]: ClassTag, TDistance: ClassTag]: ClassTag[TIndex[TId, TVector, TItem, TDistance]]
}

private[knn] trait IndexCreator extends IndexType {

  /** Create the index used to do the nearest neighbor search.
    *
    * @param dimensions
    *   dimensionality of the items stored in the index
    * @param maxItemCount
    *   maximum number of items the index can hold
    * @param distanceFunction
    *   the distance function
    * @param distanceOrdering
    *   the distance ordering
    * @param idSerializer
    *   invoked for serializing ids when saving the index
    * @param itemSerializer
    *   invoked for serializing items when saving items
    *
    * @tparam TId
    *   type of the index item identifier
    * @tparam TVector
    *   type of the index item vector
    * @tparam TItem
    *   type of the index item
    * @tparam TDistance
    *   type of distance between items
    * @return
    *   the created index
    */
  protected def createIndex[
      TId,
      TVector,
      TItem <: Item[TId, TVector] with Product,
      TDistance
  ](dimensions: Int, maxItemCount: Int, distanceFunction: DistanceFunction[TVector, TDistance])(implicit
      distanceOrdering: Ordering[TDistance],
      idSerializer: ObjectSerializer[TId],
      itemSerializer: ObjectSerializer[TItem]
  ): TIndex[TId, TVector, TItem, TDistance]

  /** Create an immutable empty index.
    *
    * @tparam TId
    *   type of the index item identifier
    * @tparam TVector
    *   type of the index item vector
    * @tparam TItem
    *   type of the index item
    * @tparam TDistance
    *   type of distance between items
    * @return
    *   the created index
    */
  protected def emptyIndex[
      TId,
      TVector,
      TItem <: Item[TId, TVector] with Product,
      TDistance
  ]: TIndex[TId, TVector, TItem, TDistance]

  /** Prepares an index loaded from the initial model for adding items to it.
    *
    * @param index
    *   the index loaded from the initial model
    * @param items
    *   the items that will be added to the index
    * @return
    *   the index to add the items to
    */
  @annotation.nowarn("cat=unused-params")
  protected def prepareInitialIndex[TId, TVector, TItem <: Item[TId, TVector] with Product, TDistance](
      index: TIndex[TId, TVector, TItem, TDistance],
      items: Seq[TItem]
  ): TIndex[TId, TVector, TItem, TDistance] = index
}

private[knn] trait IndexLoader extends IndexType {

  /** Load an index
    *
    * @param inputStream
    *   InputStream to restore the index from
    * @param minCapacity
    *   loaded index needs to have space for at least this man additional items
    *
    * @tparam TId
    *   type of the index item identifier
    * @tparam TVector
    *   type of the index item vector
    * @tparam TItem
    *   type of the index item
    * @tparam TDistance
    *   type of distance between items
    * @return
    *   create an index
    */
  protected def loadIndex[TId, TVector, TItem <: Item[TId, TVector] with Product, TDistance](
      inputStream: InputStream,
      minCapacity: Int
  ): TIndex[TId, TVector, TItem, TDistance]

  /** Load the labels of an index, with room for at least `minCapacity` more items. */
  protected def loadLabels[TId: ClassTag: ObjectSerializer](
      path: Path,
      minCapacity: Int,
      hadoopConfiguration: Configuration
  ): LabelStore[TId] = {
    val inputStream = IndexFiles.fileSystem(path, hadoopConfiguration).open(path)
    try {
      LabelStore.load[TId](inputStream, minCapacity)
    } finally {
      inputStream.close()
    }
  }
}

private[knn] trait ModelCreator[TModel <: KnnModelBase[TModel]] {

  /** Creates the model to be returned from fitting the data.
    *
    * @param uid
    *   identifier
    * @param numPartitions
    *   number of partitions
    * @param numReplicas
    *   number of replicas
    * @param numThreads
    *   number of threads
    * @param sparkSession
    *   the spark session
    * @param indices
    *   map of index servers
    * @param clientFactory
    *   builds index clients
    * @param servingJob
    *   the job that serves the indices
    * @tparam TId
    *   type of the index item identifier
    * @tparam TVector
    *   type of the index item vector
    * @tparam TItem
    *   type of the index item
    * @tparam TDistance
    *   type of distance between items
    * @return
    *   model
    */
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
  ): TModel
}

/** Common params for KnnAlgorithm and KnnModel. */
@SuppressWarnings(Array("CollectionIndexOnNonIndexedSeq"))
private[knn] trait KnnModelParams extends Params with HasFeaturesCol with HasPredictionCol {

  /** Param for the column name for the query partitions.
    *
    * @group param
    */
  final val queryPartitionsCol = new Param[String](this, "queryPartitionsCol", "column name for the query partitions")

  /** @group getParam */
  final def getQueryPartitionsCol: String = $(queryPartitionsCol)

  /** Param for the column name for the query identifier. When set, a neighbor with the same identifier as the query is
    * left out of its neighbors.
    *
    * @group param
    */
  final val queryIdentifierCol =
    new Param[String](this, "queryIdentifierCol", "column name for the query identifier")

  /** @group getParam */
  final def getQueryIdentifierCol: String = $(queryIdentifierCol)

  /** Param for number of neighbors to find (> 0). Default: 5
    *
    * @group param
    */
  final val k = new IntParam(this, "k", "number of neighbors to find", ParamValidators.gt(0))

  /** @group getParam */
  final def getK: Int = $(k)

  setDefault(
    k             -> 5,
    predictionCol -> "prediction",
    featuresCol   -> "features"
  )

  /** The fields appended to the input schema, in the order of the values the result mapper appends to each row. */
  protected def outputFields(schema: StructType, identifierDataType: DataType): Seq[StructField] =
    Seq(neighborsField(schema, identifierDataType, getPredictionCol))

  /** A field holding the neighbors of a query as an array of `(neighbor, distance)` structs. */
  protected final def neighborsField(schema: StructType, identifierDataType: DataType, name: String): StructField = {
    val distanceType = schema(getFeaturesCol).dataType match {
      case ArrayType(FloatType, _)      => FloatType
      case t if Sq8Vector.isDataType(t) => FloatType
      case _                            => DoubleType
    }

    val neighborStruct = new StructType()
      .add("neighbor", identifierDataType, nullable = false)
      .add("distance", distanceType, nullable = false)

    StructField(name, new ArrayType(neighborStruct, containsNull = false))
  }

  /** Validates the input schema and appends the output fields to it.
    *
    * @param schema
    *   The input schema of the dataset.
    * @param identifierDataType
    *   The type of the identifier column
    * @return
    *   The transformed schema with the output fields added.
    * @throws java.lang.IllegalArgumentException
    *   If an output column already exists in the input schema, or is used for more than one output.
    */
  protected def validateAndTransformSchema(schema: StructType, identifierDataType: DataType): StructType = {
    val fields = outputFields(schema, identifierDataType)

    fields.map(_.name).foreach { name =>
      if (schema.fieldNames.contains(name)) {
        throw new IllegalArgumentException(s"Output column $name already exists.")
      }
      if (fields.count(_.name == name) > 1) {
        throw new IllegalArgumentException(s"Output column $name is used for more than one output.")
      }
    }

    StructType(schema.fields ++ fields)
  }
}

/** Params for knn algorithms. */
private[knn] trait KnnAlgorithmParams extends KnnModelParams {

  /** Param for the column name for the row identifier. Default: "id"
    *
    * @group param
    */
  final val identifierCol = new Param[String](this, "identifierCol", "column name for the row identifier")

  /** @group getParam */
  final def getIdentifierCol: String = $(identifierCol)

  /** Number of partitions
    *
    * @group param
    */
  final val numPartitions = new IntParam(this, "numPartitions", "number of partitions", ParamValidators.gt(0))

  /** @group getParam */
  final def getNumPartitions: Int = $(numPartitions)

  /** Param that specifies the number of index replicas to create when querying the index. More replicas means you can
    * execute more queries in parallel at the expense of increased resource usage. Default: 0
    *
    * @group param
    */
  final val numReplicas =
    new IntParam(this, "numReplicas", "number of index replicas to create when querying", ParamValidators.gtEq(0))

  /** @group getParam */
  final def getNumReplicas: Int = $(numReplicas)

  /** Param that specifies the number of threads to use.
    *
    * @group param
    */
  final val numThreads = new IntParam(this, "numThreads", "number of threads to use per index", ParamValidators.gt(0))

  /** @group getParam */
  final def getNumThreads: Int = $(numThreads)

  /** Param for the distance function to use. One of "bray-curtis", "canberra", "cosine", "correlation", "euclidean",
    * "inner-product", "manhattan" or the fully qualified classname of a distance function Default: "cosine"
    *
    * @group param
    */
  final val distanceFunction = new Param[String](this, "distanceFunction", "distance function to use")

  /** @group getParam */
  final def getDistanceFunction: String = $(distanceFunction)

  /** Param for the partition identifier
    *
    * @group param
    */
  final val partitionCol = new Param[String](this, "partitionCol", "column name for the partition identifier")

  /** @group getParam */
  final def getPartitionCol: String = $(partitionCol)

  /** Param to the initial model. All the vectors from the initial model will be included in the final output model.
    *
    * @group param
    */
  final val initialModelPath = new Param[String](this, "initialModelPath", "path to the initial model")

  /** @group getParam */
  final def getInitialModelPath: String = $(initialModelPath)

  setDefault(identifierCol -> "id", distanceFunction -> DistanceFunctionNames.Cosine, numReplicas -> 0)
}

private[knn] object KnnModelWriter {

  /** Params that [[ModelParameters]] holds in fields of their own. */
  private val ParamsWithFields = Set(
    "featuresCol",
    "predictionCol",
    "k",
    "queryPartitionsCol",
    "partitionedByColumn",
    "distanceFunction",
    "quantizerFingerprint",
    "hasLabels"
  )

  /** The JSON encoded values of the params that are set on the model and have no field of their own. */
  def otherParams(model: Params): Map[String, String] =
    model
      .extractParamMap()
      .toSeq
      .collect {
        case ParamPair(param, value) if model.isSet(param) && !ParamsWithFields.contains(param.name) =>
          param.name -> param.jsonEncode(value)
      }
      .toMap

  private implicit val format: Formats = DefaultFormats.withLong
}

/** Persists a knn model.
  *
  * @param instance
  *   the instance to persist
  *
  * @tparam TModel
  *   type of the model
  * @tparam TId
  *   type of the index item identifier
  * @tparam TVector
  *   type of the index item vector
  * @tparam TItem
  *   type of the index item
  * @tparam TDistance
  *   type of distance
  * @tparam TIndex
  *   type of the index
  */
private[knn] class KnnModelWriter[
    TModel <: KnnModelBase[TModel],
    TId: TypeTag,
    TVector: TypeTag,
    TItem <: Item[TId, TVector] with Product,
    TDistance,
    TIndex <: Index[TId, TVector, TItem, TDistance]
](instance: TModel with KnnModelOps[TModel, TId, TVector, TItem, TDistance, TIndex])
    extends MLWriter {

  import KnnModelWriter._

  override protected def saveImpl(path: String): Unit = {
    instance.assertServing()

    val indicesPath = IndexFiles.executorPath(new Path(path, "indices")).toString

    val labelsPathOption =
      if (instance.getHasLabels) Some(IndexFiles.executorPath(new Path(path, "labels")).toString) else None

    val client = instance.clientFactory.create(instance.indexAddresses, instance.servingJob.security)
    try {
      client.saveIndex(indicesPath, labelsPathOption)
    } finally {
      client.shutdown()
    }

    val metadata = ModelMetaData(
      `class` = instance.getClass.getName,
      timestamp = System.currentTimeMillis(),
      sparkVersion = sc.version,
      uid = instance.uid,
      identifierType = typeDescription[TId],
      vectorType = typeDescription[TVector],
      numPartitions = instance.numPartitions,
      numReplicas = instance.numReplicas,
      numThreads = instance.numThreads,
      paramMap = ModelParameters(
        featuresCol = instance.getFeaturesCol,
        predictionCol = instance.getPredictionCol,
        k = instance.getK,
        queryPartitionsCol = Option(instance.queryPartitionsCol).filter(instance.isSet).map(instance.getOrDefault),
        partitionedByColumn = instance.get(instance.partitionedByColumn),
        distanceFunction = instance.get(instance.distanceFunction),
        quantizerFingerprint = instance.get(instance.quantizerFingerprint),
        hasLabels = instance.get(instance.hasLabels),
        otherParams = Some(KnnModelWriter.otherParams(instance))
      )
    )

    // Avoid saveAsTextFile since it runs on an executor, and we don’t want to allocate one core just for saving the model.
    val metadataPath = new Path(path, "metadata")

    val fs = metadataPath.getFileSystem(sc.hadoopConfiguration)

    val jsonPath = new Path(metadataPath, "part-00000")
    val out      = fs.create(jsonPath)
    try {
      out.write(write(metadata).getBytes(StandardCharsets.UTF_8))
    } finally {
      out.close()
    }

    fs.create(new Path(metadataPath, "_SUCCESS")).close()

  }
}

/** Reads a knn model from persistent storage.
  *
  * @tparam TModel
  *   type of model
  */
private[knn] abstract class KnnModelReader[TModel <: KnnModelBase[TModel]]
    extends MLReader[TModel]
    with IndexLoader
    with IndexServing
    with ModelCreator[TModel]
    with Serializable {

  override def load(path: String): TModel = {

    val metadata = ModelMetaData.load(path, sparkSession)

    (metadata.identifierType, metadata.vectorType) match {
      case (TypeNames.Int, TypeNames.FloatArray) =>
        typedLoad[Int, Array[Float], IntFloatArrayIndexItem, Float](path, metadata)
      case (TypeNames.Int, TypeNames.DoubleArray) =>
        typedLoad[Int, Array[Double], IntDoubleArrayIndexItem, Double](path, metadata)
      case (TypeNames.Int, TypeNames.Vector) =>
        typedLoad[Int, Vector, IntVectorIndexItem, Double](path, metadata)

      case (TypeNames.Long, TypeNames.FloatArray) =>
        typedLoad[Long, Array[Float], LongFloatArrayIndexItem, Float](path, metadata)
      case (TypeNames.Long, TypeNames.DoubleArray) =>
        typedLoad[Long, Array[Double], LongDoubleArrayIndexItem, Double](path, metadata)
      case (TypeNames.Long, TypeNames.Vector) =>
        typedLoad[Long, Vector, LongVectorIndexItem, Double](path, metadata)

      case (TypeNames.String, TypeNames.FloatArray) =>
        typedLoad[String, Array[Float], StringFloatArrayIndexItem, Float](path, metadata)
      case (TypeNames.String, TypeNames.DoubleArray) =>
        typedLoad[String, Array[Double], StringDoubleArrayIndexItem, Double](path, metadata)
      case (TypeNames.String, TypeNames.Vector) =>
        typedLoad[String, Vector, StringVectorIndexItem, Double](path, metadata)

      case (TypeNames.Int, TypeNames.Sq8Vector) =>
        typedLoad[Int, Sq8Vector, IntSq8VectorIndexItem, Float](path, metadata)
      case (TypeNames.Long, TypeNames.Sq8Vector) =>
        typedLoad[Long, Sq8Vector, LongSq8VectorIndexItem, Float](path, metadata)
      case (TypeNames.String, TypeNames.Sq8Vector) =>
        typedLoad[String, Sq8Vector, StringSq8VectorIndexItem, Float](path, metadata)
      case (identifierType, vectorType) =>
        throw new IllegalStateException(
          s"Cannot create model for identifier type $identifierType and vector type $vectorType."
        )
    }
  }

  @SuppressWarnings(Array("MaxParameters"))
  private def typedLoad[
      TId: TypeTag: ClassTag,
      TVector: TypeTag: ClassTag,
      TItem <: Item[TId, TVector] with Product: TypeTag: ClassTag,
      TDistance: TypeTag: ClassTag
  ](path: String, metadata: ModelMetaData)(implicit
      indexServerFactory: IndexServerFactory[TId, TVector, TItem, TDistance],
      clientFactory: IndexClientFactory[TId, TVector, TDistance],
      idSerializer: ObjectSerializer[TId]
  ): TModel = {

    val indicesPath = IndexFiles.executorPath(new Path(path, "indices"))

    val hasLabels  = metadata.paramMap.hasLabels.getOrElse(false)
    val labelsPath = IndexFiles.executorPath(new Path(path, "labels"))

    val serializableConfiguration = new SerializableConfiguration(sc.hadoopConfiguration)

    val partitionPaths = (0 until metadata.numPartitions).map { partitionId =>
      partitionId -> new Path(indicesPath, partitionId.toString)
    }

    val loadedIndexRdd = sc
      .makeRDD(partitionPaths)
      .partitionBy(new PartitionIdPartitioner(metadata.numPartitions))
      .mapPartitions { it =>
        val (partitionId, indexPath) = it.next()
        val fs                       = IndexFiles.fileSystem(indexPath, serializableConfiguration.value)

        logInfo(partitionId, s"Loading index from $indexPath")
        val inputStream = fs.open(indexPath)
        val index       = loadIndex[TId, TVector, TItem, TDistance](inputStream, 0)
        logInfo(partitionId, s"Finished loading index from $indexPath")

        val labels =
          if (hasLabels)
            Some(loadLabels[TId](new Path(labelsPath, partitionId.toString), 0, serializableConfiguration.value))
          else None

        Iterator(index -> labels)
      }

    val indexRdd = withThreads(loadedIndexRdd, metadata.numThreads)

    val jobGroup              = metadata.uid + "_" + System.nanoTime()
    val (servers, servingJob) = serve(jobGroup, indexRdd, metadata.numReplicas, metadata.numThreads)

    val model = createModel(
      metadata.uid,
      metadata.numPartitions,
      metadata.numReplicas,
      metadata.numThreads,
      sparkSession,
      servers,
      clientFactory,
      servingJob
    )

    val params = metadata.paramMap

    params.partitionedByColumn.foreach(model.setPartitionedByColumn)
    params.hasLabels.foreach(model.setHasLabels)
    params.distanceFunction.foreach(model.setDistanceFunction)
    params.quantizerFingerprint.foreach(model.setQuantizerFingerprint)
    params.otherParams.foreach(model.setEncodedParams)

    params.queryPartitionsCol
      .fold(model)(model.setQueryPartitionsCol)
      .setFeaturesCol(params.featuresCol)
      .setPredictionCol(params.predictionCol)
      .setK(params.k)
  }

}

/** Base class for nearest neighbor search models.
  *
  * @tparam TModel
  *   type of the model
  */
private[knn] abstract class KnnModelBase[TModel <: KnnModelBase[TModel]]
    extends Model[TModel]
    with KnnModelParams
    with AutoCloseable {

  private[knn] val sparkSession: SparkSession

  private[knn] def servingJob: ServingJob

  /** Param for whether the index items were partitioned by a partition column (true) or by identifier (false). Unset
    * when a loaded model does not record it.
    *
    * @group param
    */
  final val partitionedByColumn = new BooleanParam(
    this,
    "partitionedByColumn",
    "whether the index items were partitioned by a partition column (true) or by identifier (false)"
  )

  private[knn] def setPartitionedByColumn(value: Boolean): this.type = set(partitionedByColumn, value)

  /** Param for the distance function the index was built with. Unset when a loaded model does not record it.
    *
    * @group param
    */
  final val distanceFunction = new Param[String](this, "distanceFunction", "distance function the index was built with")

  private[knn] def setDistanceFunction(value: String): this.type = set(distanceFunction, value)

  /** Param for the fingerprint of the quantizer model that produced the codes in the index. Unset when the index does
    * not hold codes, or when their column carried no quantizer metadata.
    *
    * @group param
    */
  final val quantizerFingerprint = new Param[String](
    this,
    "quantizerFingerprint",
    "fingerprint of the quantizer model that produced the codes in the index"
  )

  private[knn] def setQuantizerFingerprint(value: String): this.type = set(quantizerFingerprint, value)

  /** Param for whether the index servers hold the label and weight of every item. Default: false
    *
    * @group param
    */
  final val hasLabels =
    new BooleanParam(this, "hasLabels", "whether the index servers hold the label and weight of every item")

  final def getHasLabels: Boolean = $(hasLabels)

  private[knn] def setHasLabels(value: Boolean): this.type = set(hasLabels, value)

  setDefault(hasLabels -> false)

  /** @group setParam */
  def setQueryPartitionsCol(value: String): this.type = set(queryPartitionsCol, value)

  /** @group setParam */
  def setQueryIdentifierCol(value: String): this.type = set(queryIdentifierCol, value)

  /** @group setParam */
  def setFeaturesCol(value: String): this.type = set(featuresCol, value)

  /** @group setParam */
  def setPredictionCol(value: String): this.type = set(predictionCol, value)

  /** @group setParam */
  def setK(value: Int): this.type = set(k, value)

  /** Sets params from their JSON encoded values, ignoring names this model has no param for. */
  private[knn] def setEncodedParams(encoded: Map[String, String]): this.type = {
    encoded.foreach { case (name, json) =>
      if (hasParam(name)) {
        val param = getParam(name)
        set(param, param.jsonDecode(json))
      }
    }
    this
  }

  def isClosed: Boolean = servingJob.isClosed

  def partitionSummaries(): DataFrame

  private[knn] def assertServing(): Unit = {
    if (isClosed) {
      throw new IllegalStateException("Model is closed.")
    }

    servingJob.job.value.foreach {
      case Failure(e) =>
        throw new IllegalStateException(
          s"Index servers for this model stopped: ${e.getMessage}. Refit or reload the model.",
          e
        )
      case Success(_) =>
        throw new IllegalStateException("Index servers for this model stopped. Refit or reload the model.")
    }
  }

  /** Releases the spark resources associated with this model and its copies. Afterward none of them can be used */
  override def close(): Unit = servingJob.close()

}

/** The Spark job that serves the indices of a model, shared by the model and its copies.
  *
  * @param sparkContext
  *   the spark context the job runs in
  * @param jobGroup
  *   job group of the job
  * @param job
  *   the running job
  * @param security
  *   secures the calls to the index servers
  * @param tasks
  *   counts the running tasks of the job
  */
private[knn] final class ServingJob(
    sparkContext: SparkContext,
    val jobGroup: String,
    val job: Future[_],
    val security: TransportSecurity,
    tasks: ServingTasks
) {

  private val stopper = new ServingJob.Stopper(sparkContext, jobGroup, tasks)

  ServingJob.Cleaner.register(this, stopper)

  def isClosed: Boolean = stopper.isStopped

  /** Cancels the job and waits until its tasks have ended, or until [[ServingJob.StopTimeout]] has passed. */
  def close(): Unit = stopper.stop()
}

private[knn] object ServingJob extends Logging {

  /** How long closing a model waits for its index servers to stop. */
  val StopTimeout: FiniteDuration = 30.seconds

  /** Stops the Spark job of a [[ServingJob]]. */
  private final class Stopper(sparkContext: SparkContext, jobGroup: String, tasks: ServingTasks) {

    @volatile private var stopped = false

    def isStopped: Boolean = stopped

    def stop(): Unit = {
      sparkContext.cancelJobGroup(jobGroup)
      stopped = true

      val deadline = System.nanoTime() + StopTimeout.toNanos
      while (!sparkContext.isStopped && tasks.running > 0 && System.nanoTime() < deadline) {
        Thread.sleep(50)
      }

      if (!sparkContext.isStopped && tasks.running > 0) {
        logWarning(s"Index servers of job group $jobGroup did not stop within $StopTimeout.")
      }

      sparkContext.removeSparkListener(tasks)
    }

    def stopIfOpen(): Unit =
      if (!stopped && !sparkContext.isStopped) {
        logWarning(
          s"A model was garbage collected without being closed, stopping the index servers of job group $jobGroup. " +
            "Close models when you no longer need them."
        )
        stop()
      }
  }

  /** Stops the job of every [[ServingJob]] that is garbage collected while it is open. */
  private object Cleaner {

    private val queue = new ReferenceQueue[ServingJob]()

    private val references = ConcurrentHashMap.newKeySet[StopperReference]()

    private final class StopperReference(job: ServingJob, val stopper: Stopper)
        extends PhantomReference[ServingJob](job, queue)

    private lazy val thread: Thread = {
      val cleanerThread = new Thread(() => run(), "hnswlib-serving-job-cleaner")
      cleanerThread.setDaemon(true)
      cleanerThread.start()
      cleanerThread
    }

    def register(job: ServingJob, stopper: Stopper): Unit = {
      thread
      references.add(new StopperReference(job, stopper))
    }

    private def run(): Unit =
      while (true) {
        queue.remove() match {
          case reference: StopperReference =>
            references.remove(reference)
            try {
              reference.stopper.stopIfOpen()
            } catch {
              case NonFatal(e) => logWarning("Failed to stop the index servers of a garbage collected model.", e)
            }
          case _ =>
        }
      }
  }
}

/** Holds the security of a [[ServingJob]] for the tasks of a transform, and on the driver the job itself. */
private[knn] final class TransformServingJob(@transient val job: ServingJob) extends Serializable {
  val security: TransportSecurity = job.security
}

/** Counts the tasks of the jobs in a job group that have started and not yet ended. A task ends after its thread has
  * finished running it.
  *
  * @param jobGroup
  *   the job group
  */
private[knn] final class ServingTasks(jobGroup: String) extends SparkListener {

  private val stages = ConcurrentHashMap.newKeySet[Int]()

  private val runningTasks = new AtomicInteger()

  def running: Int = runningTasks.get()

  override def onJobStart(jobStart: SparkListenerJobStart): Unit =
    if (Option(jobStart.properties).exists(_.getProperty("spark.jobGroup.id") == jobGroup)) {
      jobStart.stageIds.foreach(stages.add)
    }

  override def onTaskStart(taskStart: SparkListenerTaskStart): Unit =
    if (stages.contains(taskStart.stageId)) runningTasks.incrementAndGet()

  override def onTaskEnd(taskEnd: SparkListenerTaskEnd): Unit =
    if (stages.contains(taskEnd.stageId)) runningTasks.decrementAndGet()
}

/** Contains the core knn search logic
  *
  * @tparam TModel
  *   type of the model
  * @tparam TId
  *   type of the index item identifier
  * @tparam TVector
  *   type of the index item vector
  * @tparam TItem
  *   type of the index item
  * @tparam TDistance
  *   type of distance between items
  * @tparam TIndex
  *   type of the index
  */
@SuppressWarnings(Array("CollectionIndexOnNonIndexedSeq"))
private[knn] trait KnnModelOps[
    TModel <: KnnModelBase[TModel],
    TId,
    TVector,
    TItem <: Item[TId, TVector] with Product,
    TDistance,
    TIndex <: Index[TId, TVector, TItem, TDistance]
] {
  this: TModel with KnnModelParams =>

  implicit protected def idTypeTag: TypeTag[TId]

  implicit protected def vectorTypeTag: TypeTag[TVector]

  private[knn] def numPartitions: Int

  private[knn] def numReplicas: Int

  private[knn] def numThreads: Int

  private[knn] def indexAddresses: Map[PartitionAndReplica, InetSocketAddress]

  private[knn] def clientFactory: IndexClientFactory[TId, TVector, TDistance]

  protected def loadIndex(in: InputStream): TIndex

  /** Turns the neighbors of a query into the values this model appends to the query row. */
  protected def resultMapper: ResultMapper[TId, TDistance] = new SimilarityResultMapper[TId, TDistance]

  override def transform(dataset: Dataset[_]): DataFrame = {
    assertServing()

    val spark              = dataset.sparkSession
    val localIndexAddr     = indexAddresses
    val localClientFactory = clientFactory
    val transformJob       = new TransformServingJob(servingJob)
    val k                  = getK
    val featuresCol        = getFeaturesCol
    val partitionsColOpt   = if (isDefined(queryPartitionsCol)) Some(getQueryPartitionsCol) else None
    val identifierColOpt   = if (isDefined(queryIdentifierCol)) Some(getQueryIdentifierCol) else None
    val mapper             = resultMapper

    val outputSchema = transformSchema(dataset.schema)

    val rowRdd = dataset
      .toDF()
      .rdd
      .mapPartitions { it =>
        val queryIterator = new QueryIterator(
          localIndexAddr,
          localClientFactory,
          transformJob.security,
          it,
          batchSize = 1000,
          k,
          featuresCol,
          partitionsColOpt,
          identifierColOpt,
          mapper
        )
        TaskContext.get().addTaskCompletionListener[Unit](_ => queryIterator.close())
        queryIterator
      }
    spark.createDataFrame(rowRdd, outputSchema)
  }

  // todo maybe center point, count, hosts
  override def partitionSummaries(): DataFrame = {

    import sparkSession.implicits._

    assertServing()

    val client    = clientFactory.create(indexAddresses, servingJob.security)
    val summaries =
      try {
        client.partitionSummaries()
      } finally {
        client.shutdown()
      }
    summaries.toSeq.toDF()
  }

  override def transformSchema(schema: StructType): StructType = {
    val expectedVectorType = typeDescription[TVector]
    val actualVectorType   = schema(getFeaturesCol).dataType match {
      case ArrayType(FloatType, _)      => TypeNames.FloatArray
      case ArrayType(DoubleType, _)     => TypeNames.DoubleArray
      case VectorType                   => TypeNames.Vector
      case t if Sq8Vector.isDataType(t) => TypeNames.Sq8Vector
      case other                        => other.simpleString
    }

    if (actualVectorType != expectedVectorType) {
      throw new IllegalArgumentException(
        s"Column $getFeaturesCol is of type $actualVectorType but the index holds vectors of type $expectedVectorType."
      )
    }

    if (actualVectorType == TypeNames.Sq8Vector) {
      val queryFingerprint = QuantizerMetadata.fromMetadata(schema(getFeaturesCol).metadata).map(_.fingerprint)
      (get(quantizerFingerprint), queryFingerprint) match {
        case (Some(expected), Some(actual)) if expected != actual =>
          throw new IllegalArgumentException(
            s"Column $getFeaturesCol was produced by a different quantizer model than the codes in the index."
          )
        case (Some(_), Some(_)) =>
        case _                  =>
          logWarning(
            s"Cannot check that the codes in column $getFeaturesCol come from the quantizer model the index was " +
              "built with, because the column or the model carries no quantizer metadata."
          )
      }
    }

    val idDataType = ScalaReflection.encoderFor[TId].dataType

    if (isDefined(queryIdentifierCol) && schema(getQueryIdentifierCol).dataType != idDataType) {
      throw new IllegalArgumentException(
        s"Column $getQueryIdentifierCol is of type ${schema(getQueryIdentifierCol).dataType.simpleString} " +
          s"but the index holds identifiers of type ${idDataType.simpleString}."
      )
    }

    validateAndTransformSchema(schema, idDataType)
  }

}

@SuppressWarnings(Array("MaxParameters", "CollectionIndexOnNonIndexedSeq"))
private[knn] abstract class KnnAlgorithm[TModel <: KnnModelBase[TModel]](override val uid: String)
    extends Estimator[TModel]
    with ModelLogging
    with KnnAlgorithmParams
    with IndexCreator
    with IndexLoader
    with IndexServing
    with DefaultParamsWritable
    with ModelCreator[TModel] {

  /** @group setParam */
  def setIdentifierCol(value: String): this.type = set(identifierCol, value)

  /** @group setParam */
  def setPartitionCol(value: String): this.type = set(partitionCol, value)

  /** @group setParam */
  def setQueryPartitionsCol(value: String): this.type = set(queryPartitionsCol, value)

  /** @group setParam */
  def setQueryIdentifierCol(value: String): this.type = set(queryIdentifierCol, value)

  /** @group setParam */
  def setFeaturesCol(value: String): this.type = set(featuresCol, value)

  /** @group setParam */
  def setPredictionCol(value: String): this.type = set(predictionCol, value)

  /** @group setParam */
  def setK(value: Int): this.type = set(k, value)

  /** @group setParam */
  def setNumPartitions(value: Int): this.type = set(numPartitions, value)

  /** @group setParam */
  def setDistanceFunction(value: String): this.type = set(distanceFunction, value)

  /** @group setParam */
  def setNumReplicas(value: Int): this.type = set(numReplicas, value)

  /** @group setParam */
  def setNumThreads(value: Int): this.type = set(numThreads, value)

  /** @group setParam */
  def setInitialModelPath(value: String): this.type = set(initialModelPath, value)

  /** Columns holding the label and weight the index servers keep for every item, or None when they keep no labels. */
  protected def labelColumns: Option[LabelColumns] = None

  override def fit(dataset: Dataset[_]): TModel = {

    if (isSet(partitionCol) && dataset.schema(getPartitionCol).dataType != IntegerType) {
      throw new IllegalArgumentException(s"partition column $getPartitionCol is not an integer.")
    }

    val identifierType = dataset.schema(getIdentifierCol).dataType
    val vectorType     = dataset.schema(getFeaturesCol).dataType

    val model = (identifierType, vectorType) match {
      case (IntegerType, ArrayType(FloatType, _)) => typedFit[Int, Array[Float], IntFloatArrayIndexItem, Float](dataset)
      case (IntegerType, ArrayType(DoubleType, _)) =>
        typedFit[Int, Array[Double], IntDoubleArrayIndexItem, Double](dataset)
      case (IntegerType, VectorType)            => typedFit[Int, Vector, IntVectorIndexItem, Double](dataset)
      case (LongType, ArrayType(FloatType, _))  => typedFit[Long, Array[Float], LongFloatArrayIndexItem, Float](dataset)
      case (LongType, ArrayType(DoubleType, _)) =>
        typedFit[Long, Array[Double], LongDoubleArrayIndexItem, Double](dataset)
      case (LongType, VectorType)                => typedFit[Long, Vector, LongVectorIndexItem, Double](dataset)
      case (StringType, ArrayType(FloatType, _)) =>
        typedFit[String, Array[Float], StringFloatArrayIndexItem, Float](dataset)
      case (StringType, ArrayType(DoubleType, _)) =>
        typedFit[String, Array[Double], StringDoubleArrayIndexItem, Double](dataset)
      case (StringType, VectorType) => typedFit[String, Vector, StringVectorIndexItem, Double](dataset)
      case (IntegerType, t) if Sq8Vector.isDataType(t) =>
        typedFit[Int, Sq8Vector, IntSq8VectorIndexItem, Float](dataset)
      case (LongType, t) if Sq8Vector.isDataType(t) =>
        typedFit[Long, Sq8Vector, LongSq8VectorIndexItem, Float](dataset)
      case (StringType, t) if Sq8Vector.isDataType(t) =>
        typedFit[String, Sq8Vector, StringSq8VectorIndexItem, Float](dataset)
      case _ =>
        throw new IllegalArgumentException(
          "Cannot create index for items with identifier of type " +
            s"${identifierType.simpleString} and vector of type ${vectorType.simpleString}. " +
            "Supported identifiers are string, int, long and string. " +
            "Supported vectors are array<float>, array<double>, vector and sq8 codes."
        )
    }

    val quantizerFingerprintOption = QuantizerMetadata
      .fromMetadata(dataset.schema(getFeaturesCol).metadata)
      .map(_.fingerprint)
      .orElse(initialModelMetadataOption(dataset.sparkSession).flatMap(_.paramMap.quantizerFingerprint))

    val configured = copyValues(model)
      .setPartitionedByColumn(isDefined(partitionCol))
      .setDistanceFunction(getDistanceFunction)
      .setHasLabels(labelColumns.isDefined)

    quantizerFingerprintOption.fold(configured)(configured.setQuantizerFingerprint)
  }

  protected def initialModelMetadataOption(spark: SparkSession): Option[ModelMetaData] =
    Option(initialModelPath).filter(isSet).map(getOrDefault).map(ModelMetaData.load(_, spark))

  override def transformSchema(schema: StructType): StructType =
    validateAndTransformSchema(schema, schema(getIdentifierCol).dataType)

  @SuppressWarnings(Array("MaxParameters"))
  private def typedFit[
      TId: TypeTag: ClassTag,
      TVector: TypeTag: ClassTag,
      TItem <: Item[TId, TVector] with Product: TypeTag: ClassTag,
      TDistance: TypeTag: ClassTag
  ](dataset: Dataset[_])(implicit
      distanceNumeric: Numeric[TDistance],
      distanceFunctionFactory: String => DistanceFunction[TVector, TDistance],
      idSerializer: ObjectSerializer[TId],
      itemSerializer: ObjectSerializer[TItem],
      indexServerFactory: IndexServerFactory[TId, TVector, TItem, TDistance],
      indexClientFactory: IndexClientFactory[TId, TVector, TDistance]
  ): TModel = {

    val sc           = dataset.sparkSession
    val sparkContext = sc.sparkContext

    if (!isSet(initialModelPath) || isSet(distanceFunction)) {
      distanceFunctionFactory(getDistanceFunction)
    }

    val labelColumnsOption = labelColumns

    val partitionedIndexItems = partitionIndexDataset[TItem](dataset, labelColumnsOption)

    // On each partition collect all the items into memory and construct the HNSW indices.
    // Save these indices to the hadoop filesystem

    val initialModelPathOption = Option(initialModelPath).filter(isSet).map(getOrDefault)

    val initialModelMetadataOption = initialModelPathOption.map { path =>
      logInfo(s"Reading initial model index metadata from $path")
      ModelMetaData.load(path, sc)
    }

    initialModelMetadataOption.foreach { metadata =>
      assert(metadata.numPartitions == getNumPartitions, "Number of partitions of initial model does not match")
      assert(metadata.identifierType == typeDescription[TId], "Identifier type of initial model does not match")
      assert(metadata.vectorType == typeDescription[TVector], "Vector type of initial model does not match")

      metadata.paramMap.partitionedByColumn.foreach { initialPartitionedByColumn =>
        if (initialPartitionedByColumn && !isDefined(partitionCol)) {
          throw new IllegalArgumentException(
            "The initial model was partitioned by a partition column, so partitionCol must be set."
          )
        }
        if (!initialPartitionedByColumn && isDefined(partitionCol)) {
          throw new IllegalArgumentException(
            "The initial model was partitioned by identifier, so partitionCol must not be set."
          )
        }
      }

      val datasetFingerprint =
        QuantizerMetadata.fromMetadata(dataset.schema(getFeaturesCol).metadata).map(_.fingerprint)
      if (metadata.paramMap.quantizerFingerprint.exists(initial => datasetFingerprint.exists(_ != initial))) {
        throw new IllegalArgumentException(
          s"Column $getFeaturesCol was produced by a different quantizer model than the codes in the initial model."
        )
      }

      val initialHasLabels = metadata.paramMap.hasLabels.getOrElse(false)
      if (initialHasLabels && labelColumnsOption.isEmpty) {
        throw new IllegalArgumentException("The initial model holds labels, so the items must have labels too.")
      }
      if (!initialHasLabels && labelColumnsOption.isDefined) {
        throw new IllegalArgumentException("The initial model holds no labels, so the items cannot have labels.")
      }

      metadata.paramMap.distanceFunction
        .filter(initial => isSet(distanceFunction) && initial != getDistanceFunction)
        .foreach { initial =>
          throw new IllegalArgumentException(
            s"The initial model uses distance function $initial, so distanceFunction cannot be set to $getDistanceFunction."
          )
        }
    }

    val serializableConfiguration = new SerializableConfiguration(sparkContext.hadoopConfiguration)

    val initialIndicesPathOption =
      initialModelPathOption.map(path => IndexFiles.executorPath(new Path(path, "indices")))

    val initialLabelsPathOption =
      initialModelPathOption.map(path => IndexFiles.executorPath(new Path(path, "labels")))

    val numThreads = getNumThreads

    val builtIndexRdd = partitionedIndexItems
      .mapPartitions(
        (it: Iterator[(TItem, Double, Double)]) => {

          val labeledItems = it.toSeq
          val items        = labeledItems.map(_._1)

          val partitionId = TaskContext.getPartitionId()

          val existingIndexOption = initialIndicesPathOption
            .map { indicesDir =>
              val indexPath = new Path(indicesDir, partitionId.toString)
              val fs        = IndexFiles.fileSystem(indexPath, serializableConfiguration.value)

              logInfo(partitionId, s"Loading existing index from $indexPath")
              val inputStream = fs.open(indexPath)
              loadIndex[TId, TVector, TItem, TDistance](inputStream, items.size)
            }

          val labelsOption = labelColumnsOption.map { _ =>
            val store = initialLabelsPathOption.fold(LabelStore[TId](items.size)) { labelsDir =>
              loadLabels[TId](new Path(labelsDir, partitionId.toString), items.size, serializableConfiguration.value)
            }
            labeledItems.foreach { case (item, label, weight) => store.put(item.id, label, weight) }
            store
          }

          logInfo(partitionId, s"started indexing ${items.size} items on host ${InetAddress.getLocalHost.getHostName}")

          val index = existingIndexOption
            .filter(_.nonEmpty)
            .map(prepareInitialIndex[TId, TVector, TItem, TDistance](_, items))
            .getOrElse(
              items.headOption.fold(emptyIndex[TId, TVector, TItem, TDistance]) { item =>
                createIndex[TId, TVector, TItem, TDistance](
                  item.dimensions,
                  items.size,
                  distanceFunctionFactory(getDistanceFunction)
                )
              }
            )

          index.addAll(
            items,
            progressUpdateInterval = 5000,
            listener = (workDone, max) => logDebug(f"partition $partitionId%04d: Indexed $workDone of $max items"),
            numThreads = numThreads
          )

          logInfo(partitionId, s"finished indexing ${items.size} items, the index uses ${index.ramBytesUsed} bytes")

          Iterator(index -> labelsOption)
        },
        preservesPartitioning = true
      )

    val indexRdd = withThreads(builtIndexRdd, numThreads)

    val jobGroup = uid + "_" + System.nanoTime()

    val (registrations, servingJob) =
      serve[TId, TVector, TItem, TDistance](jobGroup, indexRdd, getNumReplicas, numThreads)

    logInfo("All index replicas have successfully registered.")

    registrations.toList
      .sortBy { case (pnr, _) => (pnr.partitionNum, pnr.replicaNum) }
      .foreach { case (pnr, a) =>
        logInfo(pnr.partitionNum, pnr.replicaNum, s"Index registered as ${a.getHostName}:${a.getPort}")
      }

    createModel[TId, TVector, TItem, TDistance](
      uid,
      getNumPartitions,
      getNumReplicas,
      getNumThreads,
      sc,
      registrations,
      indexClientFactory,
      servingJob
    )
  }

  /** Reads the items with their label and weight from the dataset and partitions them over numPartitions partitions, by
    * the partition column when it is set and by a hash of the identifier otherwise. Without label columns, items get
    * label NaN and weight 1.
    */
  private def partitionIndexDataset[TItem <: Item[_, _] with Product: ClassTag: TypeTag](
      dataset: Dataset[_],
      labelColumnsOption: Option[LabelColumns]
  ): RDD[(TItem, Double, Double)] = {
    import dataset.sparkSession.implicits._

    val partition = if (isDefined(partitionCol)) col(getPartitionCol) else lit(0)
    val item      = struct(col(getIdentifierCol).as("id"), col(getFeaturesCol).as("vector"))

    labelColumnsOption match {
      case Some(LabelColumns(labelCol, weightColOption)) =>
        val weight = weightColOption.fold(lit(1.0))(col(_).cast(DoubleType))
        val rows   = dataset
          .select(partition, item, col(labelCol).cast(DoubleType), weight)
          .as[(Int, TItem, Double, Double)]
          .rdd
          .map { case (partitionId, indexItem, label, w) => partitionId -> ((indexItem, label, w)) }
        partitionItems(rows)(_._1.id)
      case None =>
        val rows = dataset.select(partition, item).as[(Int, TItem)].rdd
        partitionItems(rows)(_.id).map(indexItem => (indexItem, Double.NaN, 1.0))
    }
  }

  private def partitionItems[T: ClassTag](rows: RDD[(Int, T)])(id: T => Any): RDD[T] =
    if (isDefined(partitionCol)) rows.partitionBy(new PartitionIdPartitioner(getNumPartitions)).values
    else rows.values.keyBy(id).partitionBy(new HashPartitioner(getNumPartitions)).values

}

/** Partitioner that uses precomputed partitions. Each partition id is its own partition
  *
  * @param numPartitions
  *   number of partitions
  */
private[knn] class PartitionIdPartitioner(override val numPartitions: Int) extends Partitioner {
  override def getPartition(key: Any): Int = key match {
    case k: Int if k >= 0 && k < numPartitions => k
    case k: Int                                =>
      throw new IllegalArgumentException(
        s"Partition $k is out of range, it must be between 0 and ${numPartitions - 1}."
      )
    case _ => throw new IllegalArgumentException("Partition key is not an integer.")
  }
}

/** Partitioner that uses precomputed partitions. Each unique partition and replica combination its own partition
  *
  * @param partitions
  *   the total number of partitions
  * @param replicas
  *   the total number of replicas
  */
private[knn] class PartitionReplicaIdPartitioner(partitions: Int, replicas: Int) extends Partitioner {

  override def numPartitions: Int = partitions + (replicas * partitions)

  override def getPartition(key: Any): Int = key match {
    case (partition: Int, replica: Int) => partition + (replica * partitions)
    case _ => throw new IllegalArgumentException("Partition key is not z pair of integers.")
  }
}

private[knn] trait ModelLogging extends Logging {
  protected def logInfo(partition: Int, message: String): Unit = logInfo(f"partition $partition%04d: $message")

  protected def logInfo(partition: Int, replica: Int, message: String): Unit = logInfo(
    f"partition $partition%04d replica $replica%04d: $message"
  )
}

private[knn] trait IndexServing extends ModelLogging with IndexType {

  /** Reserves `numThreads` cores for each task of `rdd`, so that tasks that build or load an index do not oversubscribe
    * an executor. Spark does not support task resource profiles in local mode, where all tasks run in the same JVM,
    * unless it runs tests, so there the tasks run without a reservation and may use more cores than Spark accounts for.
    */
  protected def withThreads[T](rdd: RDD[T], numThreads: Int): RDD[T] = {
    val sparkTesting = sys.env.contains("SPARK_TESTING") || sys.props.contains("spark.testing")
    if (rdd.sparkContext.isLocal && !sparkTesting) {
      rdd
    } else {
      rdd.withResources(new ResourceProfileBuilder().require(new TaskResourceRequests().cpus(numThreads)).build())
    }
  }

  /** Replicates indices and serves them by starting index servers on each partition and registering them with a central
    * registration server.
    *
    * @tparam TId
    *   type of the index item identifier
    * @tparam TVector
    *   type of the index item vector
    * @tparam TItem
    *   type of the index item
    * @tparam TDistance
    *   type of distance between items
    *
    * @param jobGroup
    *   Job group of the job that holds on the indices being served
    * @param indexRdd
    *   The indices
    * @param numReplicas
    *   The number of replicas to create for each partition of the index.
    * @param numThreads
    *   The number of threads each index server uses to answer queries.
    * @param indexServerFactory
    *   A factory for creating index servers, provided implicitly.
    * @return
    *   A map of partition and replica identifiers to their corresponding server addresses, and the job that serves the
    *   indices.
    */
  protected def serve[
      TId: ClassTag,
      TVector: ClassTag,
      TItem <: Item[TId, TVector] with Product: ClassTag,
      TDistance: ClassTag
  ](
      jobGroup: String,
      indexRdd: RDD[(TIndex[TId, TVector, TItem, TDistance], Option[LabelStore[TId]])],
      numReplicas: Int,
      numThreads: Int
  )(implicit
      indexServerFactory: IndexServerFactory[TId, TVector, TItem, TDistance]
  ): (Map[PartitionAndReplica, InetSocketAddress], ServingJob) = {

    val numPartitions = indexRdd.partitions.length

    val sparkContext              = indexRdd.sparkContext
    val serializableConfiguration = new SerializableConfiguration(sparkContext.hadoopConfiguration)

    val keyedIndexRdd = indexRdd.flatMap { indexAndLabels =>
      Range.inclusive(0, numReplicas).map { replica => (TaskContext.getPartitionId(), replica) -> indexAndLabels }
    }

    val replicaRdd =
      if (numReplicas > 0) keyedIndexRdd.partitionBy(new PartitionReplicaIdPartitioner(numPartitions, numReplicas))
      else keyedIndexRdd

    val tls           = if (GrpcTls.enabled(sparkContext.getConf)) Some(TlsCertificate.generate()) else None
    val security      = TransportSecurity(BearerToken.generate(), tls)
    val driverHost    = sparkContext.getConf.get("spark.driver.host")
    val server        = RegistrationServerFactory.create(driverHost, numPartitions, numReplicas, security)
    val serverAddress = server.start()
    try {
      val driverPort = serverAddress.getPort

      logInfo(
        s"Started registration server on $driverHost:$driverPort, TLS ${if (tls.isDefined) "enabled" else "disabled"}"
      )

      val servingRdd = replicaRdd
        .map { case ((partitionNum, replicaNum), (index, labels)) =>
          // serializing an InetSocketAddress does not always seem to give the correct hostname in docker
          val registrationAddress = new InetSocketAddress(driverHost, driverPort)
          val executorHost        = SparkEnv.get.blockManager.blockManagerId.host
          val server              =
            indexServerFactory.create(
              executorHost,
              index,
              labels,
              serializableConfiguration.value,
              numThreads,
              security
            )

          val serverAddress = server.start()

          logInfo(
            partitionNum,
            replicaNum,
            s"started index server on host ${serverAddress.getHostName}:${serverAddress.getPort}"
          )

          logInfo(
            partitionNum,
            replicaNum,
            s"registering replica at ${registrationAddress.getHostName}:${registrationAddress.getPort}"
          )
          try {
            RegistrationClient.register(registrationAddress, partitionNum, replicaNum, serverAddress, security)

            logInfo(partitionNum, replicaNum, "awaiting requests")

            while (!TaskContext.get().isInterrupted() && !server.isTerminated) {
              server.runQueuedWork(500, TimeUnit.MILLISECONDS)
            }

            logInfo(
              partitionNum,
              replicaNum,
              "Task canceled"
            )
          } finally {
            server.shutdown()
          }

          true
        }

      val serverRdd = Option(indexRdd.getResourceProfile()).fold(servingRdd)(servingRdd.withResources)

      val tasks = new ServingTasks(jobGroup)
      sparkContext.addSparkListener(tasks)

      val job = withJobGroup(sparkContext, jobGroup, "job group that holds the indices") {
        serverRdd.countAsync()
      }

      import scala.concurrent.ExecutionContext.Implicits.global

      val jobEnded =
        job.flatMap(_ =>
          Future.failed(new IllegalStateException("Index servers stopped before all of them registered."))
        )

      var registered = false
      try {
        val registrations = Await.result(Future.firstCompletedOf(Seq(server.registrations, jobEnded)), Duration.Inf)
        registered = true
        registrations -> new ServingJob(sparkContext, jobGroup, job, security, tasks)
      } finally {
        if (!registered) {
          job.cancel()
          sparkContext.removeSparkListener(tasks)
        }
      }

    } finally {
      server.shutdown()
    }

  }

  private def withJobGroup[T](sparkContext: SparkContext, groupId: String, description: String)(body: => T): T = {
    val keys     = Seq("spark.jobGroup.id", "spark.job.description", "spark.job.interruptOnCancel")
    val previous = keys.map(key => key -> sparkContext.getLocalProperty(key))

    sparkContext.setJobGroup(groupId, description)
    try body
    finally previous.foreach { case (key, value) => sparkContext.setLocalProperty(key, value) }
  }
}
