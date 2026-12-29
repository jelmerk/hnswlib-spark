package com.github.jelmerk.spark.partitioning

import java.nio.charset.StandardCharsets

import scala.collection.mutable
import scala.reflect.runtime.universe.TypeTag
import scala.util.Random

import com.github.jelmerk.hnswlib.scala.Index
import com.github.jelmerk.spark.annotation.Since
import com.github.jelmerk.spark.knn.DistanceFunctionNames
import org.apache.hadoop.fs.Path
import org.apache.spark.internal.Logging
import org.apache.spark.ml.{Estimator, Model}
import org.apache.spark.ml.linalg.SQLDataTypes.VectorType
import org.apache.spark.ml.linalg.Vector
import org.apache.spark.ml.param._
import org.apache.spark.ml.param.shared.{HasFeaturesCol, HasMaxIter, HasSeed, HasTol}
import org.apache.spark.ml.util._
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{DataFrame, Dataset, Row, SparkSession}
import org.apache.spark.sql.expressions.UserDefinedFunction
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.storage.StorageLevel
import org.json4s._
import org.json4s.jackson.Serialization

private[partitioning] trait BalancedPartitionerModelParams extends Params with HasFeaturesCol {

  private val SupportedDistances =
    Array(DistanceFunctionNames.Euclidean, DistanceFunctionNames.Cosine, DistanceFunctionNames.InnerProduct)

  /** Param for the distance function the index uses. One of `euclidean`, `cosine` or `inner-product`. `inner-product`
    * assumes vectors of unit length. Default: `cosine`
    *
    * @group param
    */
  @Since("2.1.0")
  final val distanceFunction = new Param[String](
    this,
    "distanceFunction",
    "distance function, one of euclidean, cosine or inner-product",
    ParamValidators.inArray(SupportedDistances)
  )

  /** @group getParam */
  @Since("2.1.0")
  final def getDistanceFunction: String = $(distanceFunction)

  /** Param for the name of the column the partition of an item is written to. Default: `partition`
    *
    * @group param
    */
  @Since("2.1.0")
  final val partitionCol = new Param[String](this, "partitionCol", "column name for the partition of an item")

  /** @group getParam */
  @Since("2.1.0")
  final def getPartitionCol: String = $(partitionCol)

  /** Param for the name of the column the partitions to search for a query are written to. Default: `partitions`
    *
    * @group param
    */
  @Since("2.1.0")
  final val queryPartitionsCol =
    new Param[String](this, "queryPartitionsCol", "column name for the partitions to search for a query")

  /** @group getParam */
  @Since("2.1.0")
  final def getQueryPartitionsCol: String = $(queryPartitionsCol)

  /** Param for how the partitions to search are selected. `fixed` selects the `numProbe` nearest partitions. `adaptive`
    * selects every partition whose nearest cluster is within `(1 + probeEpsilon)` times the distance to the nearest
    * cluster, at least `minProbe` and at most `maxProbe`. Default: `adaptive`
    *
    * @group param
    */
  @Since("2.1.0")
  final val probeStrategy = new Param[String](
    this,
    "probeStrategy",
    "how the partitions to search are selected, one of fixed or adaptive",
    ParamValidators.inArray(Routing.Strategies.toArray)
  )

  /** @group getParam */
  @Since("2.1.0")
  final def getProbeStrategy: String = $(probeStrategy)

  /** Param for the number of partitions to search with the `fixed` strategy. Default: 4
    *
    * @group param
    */
  @Since("2.1.0")
  final val numProbe = new IntParam(this, "numProbe", "number of partitions to search", ParamValidators.gt(0))

  /** @group getParam */
  @Since("2.1.0")
  final def getNumProbe: Int = $(numProbe)

  /** Param for the minimum number of partitions to search with the `adaptive` strategy. Default: 1
    *
    * @group param
    */
  @Since("2.1.0")
  final val minProbe =
    new IntParam(this, "minProbe", "minimum number of partitions to search", ParamValidators.gt(0))

  /** @group getParam */
  @Since("2.1.0")
  final def getMinProbe: Int = $(minProbe)

  /** Param for the maximum number of partitions to search with the `adaptive` strategy. Default: 8
    *
    * @group param
    */
  @Since("2.1.0")
  final val maxProbe =
    new IntParam(this, "maxProbe", "maximum number of partitions to search", ParamValidators.gt(0))

  /** @group getParam */
  @Since("2.1.0")
  final def getMaxProbe: Int = $(maxProbe)

  /** Param for the relative distance within which the `adaptive` strategy searches additional partitions. A query that
    * lies exactly on a cluster centroid searches only `minProbe` partitions. Default: 0.1
    *
    * @group param
    */
  @Since("2.1.0")
  final val probeEpsilon = new DoubleParam(
    this,
    "probeEpsilon",
    "relative distance within which additional partitions are searched",
    ParamValidators.gtEq(0.0)
  )

  /** @group getParam */
  @Since("2.1.0")
  final def getProbeEpsilon: Double = $(probeEpsilon)

  setDefault(
    distanceFunction   -> DistanceFunctionNames.Cosine,
    partitionCol       -> "partition",
    queryPartitionsCol -> "partitions",
    probeStrategy      -> Routing.Adaptive,
    numProbe           -> 4,
    minProbe           -> 1,
    maxProbe           -> 8,
    probeEpsilon       -> 0.1
  )

  protected def isSpherical: Boolean = getDistanceFunction != DistanceFunctionNames.Euclidean

  protected def validateFeatures(schema: StructType): Unit = {
    if (!schema.fieldNames.contains(getFeaturesCol)) {
      throw new IllegalArgumentException(s"Features column $getFeaturesCol does not exist.")
    }
    schema(getFeaturesCol).dataType match {
      case VectorType | ArrayType(FloatType, _) | ArrayType(DoubleType, _) =>
      case _                                                               =>
        throw new IllegalArgumentException(
          s"Features column $getFeaturesCol must be a float array, double array or vector."
        )
    }
  }

  protected def addColumn(schema: StructType, name: String, dataType: DataType): StructType = {
    validateFeatures(schema)
    if (schema.fieldNames.contains(name)) {
      throw new IllegalArgumentException(s"Output column $name already exists.")
    }
    schema.add(name, dataType, nullable = false)
  }
}

private[partitioning] trait BalancedPartitionerParams
    extends BalancedPartitionerModelParams
    with HasSeed
    with HasMaxIter
    with HasTol {

  /** Param for the number of partitions. Must match the number of partitions of the index.
    *
    * @group param
    */
  @Since("2.1.0")
  final val numPartitions = new IntParam(this, "numPartitions", "number of partitions", ParamValidators.gt(0))

  /** @group getParam */
  @Since("2.1.0")
  final def getNumPartitions: Int = $(numPartitions)

  /** Param for the number of fine clusters the partitions are built from. Default: 64 times `numPartitions`
    *
    * @group param
    */
  @Since("2.1.0")
  final val numFineClusters =
    new IntParam(this, "numFineClusters", "number of fine clusters", ParamValidators.gt(0))

  /** @group getParam */
  @Since("2.1.0")
  final def getNumFineClusters: Int = $(numFineClusters)

  /** Param for the fraction of items sampled to compute the fine clusters. Default: enough items for about 100 per
    * cluster, and at least 100000
    *
    * @group param
    */
  @Since("2.1.0")
  final val sampleFraction = new DoubleParam(
    this,
    "sampleFraction",
    "fraction of items sampled to compute the fine clusters",
    ParamValidators.inRange(0.0, 1.0, lowerInclusive = false, upperInclusive = true)
  )

  /** @group getParam */
  @Since("2.1.0")
  final def getSampleFraction: Double = $(sampleFraction)

  /** Param for how much larger or smaller than the average a partition can be. Default: 0.05
    *
    * @group param
    */
  @Since("2.1.0")
  final val balanceTolerance = new DoubleParam(
    this,
    "balanceTolerance",
    "how much larger or smaller than the average a partition can be",
    ParamValidators.gtEq(0.0)
  )

  /** @group getParam */
  @Since("2.1.0")
  final def getBalanceTolerance: Double = $(balanceTolerance)

  /** Param for the split factor. Fine clusters larger than the number of items divided by `splitFactor` times
    * `numPartitions` are split. Default: 8
    *
    * @group param
    */
  @Since("2.1.0")
  final val splitFactor = new IntParam(this, "splitFactor", "split factor", ParamValidators.gt(0))

  /** @group getParam */
  @Since("2.1.0")
  final def getSplitFactor: Int = $(splitFactor)

  /** Param for the maximum number of passes that refine the partitions after packing. 0 disables refinement. Default:
    * 10
    *
    * @group param
    */
  @Since("2.1.0")
  final val maxRefinementPasses =
    new IntParam(this, "maxRefinementPasses", "maximum number of refinement passes", ParamValidators.gtEq(0))

  /** @group getParam */
  @Since("2.1.0")
  final def getMaxRefinementPasses: Int = $(maxRefinementPasses)

  /** Param for the number of fine clusters above which they are computed in two levels: a coarse clustering into about
    * the square root of the number of fine clusters, then a clustering within each coarse cluster. Default: 1024
    *
    * @group expertParam
    */
  @Since("2.1.0")
  final val twoLevelThreshold = new IntParam(
    this,
    "twoLevelThreshold",
    "number of fine clusters above which they are computed in two levels",
    ParamValidators.gt(0)
  )

  /** @group expertGetParam */
  @Since("2.1.0")
  final def getTwoLevelThreshold: Int = $(twoLevelThreshold)

  /** Param for the number of fine clusters above which nearest clusters are found with an HNSW index over the cluster
    * centroids. Up to it, every centroid is compared. Above it, fitting with the same seed can assign items to
    * different partitions on each run, because the seed does not control how the HNSW index is built. Default: 4096
    *
    * @group expertParam
    */
  @Since("2.1.0")
  final val centroidIndexThreshold = new IntParam(
    this,
    "centroidIndexThreshold",
    "number of fine clusters above which nearest clusters are found with an HNSW index",
    ParamValidators.gt(0)
  )

  /** @group expertGetParam */
  @Since("2.1.0")
  final def getCentroidIndexThreshold: Int = $(centroidIndexThreshold)

  setDefault(
    balanceTolerance       -> 0.05,
    splitFactor            -> 8,
    maxRefinementPasses    -> 10,
    twoLevelThreshold      -> 1024,
    centroidIndexThreshold -> 4096,
    maxIter                -> 20,
    tol                    -> 1e-4,
    seed                   -> 42L
  )
}

private[partitioning] object VectorExtraction extends Serializable {

  def extractor(dataType: DataType, column: String): Any => Array[Double] = dataType match {
    case VectorType                                         => { case v: Vector => v.toArray }
    case ArrayType(FloatType, _) | ArrayType(DoubleType, _) => { case v: scala.collection.Seq[_] =>
      toDoubles(v, column)
    }
    case other => throw new IllegalArgumentException(s"Unsupported vector type ${other.simpleString}.")
  }

  def vectorUdf[T: TypeTag](dataType: DataType, column: String, dimensions: Int)(
      f: Array[Double] => T
  ): UserDefinedFunction = {
    def nonNull[V <: AnyRef](value: V): V =
      Option(value).getOrElse(throw new IllegalArgumentException(s"Features column $column is null."))

    def checked(vector: Array[Double]): T = f(requireDimensions(vector, dimensions, column))

    dataType match {
      case VectorType               => udf((v: Vector) => checked(nonNull(v).toArray))
      case ArrayType(FloatType, _)  => udf((v: Seq[java.lang.Float]) => checked(toDoubles(nonNull(v), column)))
      case ArrayType(DoubleType, _) => udf((v: Seq[java.lang.Double]) => checked(toDoubles(nonNull(v), column)))
      case other => throw new IllegalArgumentException(s"Unsupported vector type ${other.simpleString}.")
    }
  }

  def requireDimensions(vector: Array[Double], dimensions: Int, column: String): Array[Double] =
    if (vector.length == dimensions) vector
    else
      throw new IllegalArgumentException(
        s"Features column $column has a vector of ${vector.length} dimensions, expected $dimensions."
      )

  private def toDoubles(values: scala.collection.Seq[_], column: String): Array[Double] =
    values.map {
      case value: java.lang.Number => value.doubleValue()
      case _ => throw new IllegalArgumentException(s"Features column $column contains a null element.")
    }.toArray
}

/** Companion class for BalancedPartitioner. */
@Since("2.1.0")
object BalancedPartitioner extends DefaultParamsReadable[BalancedPartitioner]

/** Assigns items to balanced partitions so that items close to each other end up in the same partition, and selects the
  * partitions to search for a query.
  *
  * Items are clustered into many fine clusters with k-means on a sample. Clusters that are too large are split. The
  * clusters are then packed into partitions of `(1 - balanceTolerance)` to `(1 + balanceTolerance)` times the average
  * size, keeping clusters whose items lie on the boundary between them in the same partition.
  *
  * Put the partitioner before the index in a pipeline, and set `partitionCol` and `queryPartitionsCol` on the index.
  *
  * {{{
  * val pipeline = new Pipeline().setStages(
  *   Array(
  *     new BalancedPartitioner()
  *       .setFeaturesCol("features")
  *       .setDistanceFunction("cosine")
  *       .setNumPartitions(2),
  *     new HnswSimilarity()
  *       .setIdentifierCol("id")
  *       .setFeaturesCol("features")
  *       .setDistanceFunction("cosine")
  *       .setPartitionCol("partition")
  *       .setQueryPartitionsCol("partitions")
  *       .setNumPartitions(2)
  *       .setNumThreads(2)
  *   )
  * )
  * }}}
  *
  * @see
  *   [[https://www.hnswlib-spark.org/docs/user_guide/partitioning.html Partitioning by similarity]]
  * @param uid
  *   identifier
  */
@Since("2.1.0")
class BalancedPartitioner(override val uid: String)
    extends Estimator[BalancedPartitionerModel]
    with BalancedPartitionerParams
    with Logging
    with DefaultParamsWritable {

  @Since("2.1.0")
  def this() = this(Identifiable.randomUID("balanced_partitioner"))

  /** @group setParam */
  @Since("2.1.0")
  def setFeaturesCol(value: String): this.type = set(featuresCol, value)

  /** @group setParam */
  @Since("2.1.0")
  def setDistanceFunction(value: String): this.type = set(distanceFunction, value)

  /** @group setParam */
  @Since("2.1.0")
  def setPartitionCol(value: String): this.type = set(partitionCol, value)

  /** @group setParam */
  @Since("2.1.0")
  def setQueryPartitionsCol(value: String): this.type = set(queryPartitionsCol, value)

  /** @group setParam */
  @Since("2.1.0")
  def setProbeStrategy(value: String): this.type = set(probeStrategy, value)

  /** @group setParam */
  @Since("2.1.0")
  def setNumProbe(value: Int): this.type = set(numProbe, value)

  /** @group setParam */
  @Since("2.1.0")
  def setMinProbe(value: Int): this.type = set(minProbe, value)

  /** @group setParam */
  @Since("2.1.0")
  def setMaxProbe(value: Int): this.type = set(maxProbe, value)

  /** @group setParam */
  @Since("2.1.0")
  def setProbeEpsilon(value: Double): this.type = set(probeEpsilon, value)

  /** @group setParam */
  @Since("2.1.0")
  def setNumPartitions(value: Int): this.type = set(numPartitions, value)

  /** @group setParam */
  @Since("2.1.0")
  def setNumFineClusters(value: Int): this.type = set(numFineClusters, value)

  /** @group setParam */
  @Since("2.1.0")
  def setSampleFraction(value: Double): this.type = set(sampleFraction, value)

  /** @group setParam */
  @Since("2.1.0")
  def setBalanceTolerance(value: Double): this.type = set(balanceTolerance, value)

  /** @group setParam */
  @Since("2.1.0")
  def setSplitFactor(value: Int): this.type = set(splitFactor, value)

  /** @group setParam */
  @Since("2.1.0")
  def setMaxRefinementPasses(value: Int): this.type = set(maxRefinementPasses, value)

  /** @group expertSetParam */
  @Since("2.1.0")
  def setTwoLevelThreshold(value: Int): this.type = set(twoLevelThreshold, value)

  /** @group expertSetParam */
  @Since("2.1.0")
  def setCentroidIndexThreshold(value: Int): this.type = set(centroidIndexThreshold, value)

  /** @group setParam */
  @Since("2.1.0")
  def setSeed(value: Long): this.type = set(seed, value)

  /** @group setParam */
  @Since("2.1.0")
  def setMaxIter(value: Int): this.type = set(maxIter, value)

  /** @group setParam */
  @Since("2.1.0")
  def setTol(value: Double): this.type = set(tol, value)

  override def fit(dataset: Dataset[_]): BalancedPartitionerModel = {
    validateFeatures(dataset.schema)

    if (!isDefined(numPartitions)) {
      throw new IllegalArgumentException("numPartitions must be set.")
    }

    val spherical = isSpherical
    val extract   = VectorExtraction.extractor(dataset.schema(getFeaturesCol).dataType, getFeaturesCol)
    val column    = getFeaturesCol

    def toVector(row: Row): Array[Double] = {
      if (row.isNullAt(0)) throw new IllegalArgumentException(s"Features column $column is null.")
      extract(row.get(0))
    }

    val features   = dataset.select(col(column))
    val dimensions = features.take(1).headOption.map(toVector(_).length).getOrElse {
      throw new IllegalArgumentException("Cannot fit a partitioner on an empty dataset.")
    }

    val vectors: RDD[Array[Double]] = features.rdd.map { row =>
      val vector = VectorExtraction.requireDimensions(toVector(row), dimensions, column)
      if (spherical) Centroids.normalize(vector) else vector
    }

    val numItems = dataset.count()

    val partitions        = getNumPartitions
    val requestedClusters = if (isSet(numFineClusters)) getNumFineClusters else 64 * partitions
    if (requestedClusters < partitions) {
      throw new IllegalArgumentException(
        s"numFineClusters ($requestedClusters) must be at least numPartitions ($partitions)."
      )
    }
    val fraction =
      if (isSet(sampleFraction)) getSampleFraction
      else math.min(1.0, math.max(100.0 * requestedClusters, 100000.0) / numItems)

    val sample = vectors.sample(withReplacement = false, fraction, getSeed).persist(StorageLevel.MEMORY_AND_DISK)

    try {
      val sampleSize = sample.count()
      if (sampleSize == 0) {
        throw new IllegalArgumentException("The sample is empty, increase sampleFraction.")
      }

      val numClusters = math.min(requestedClusters.toLong, sampleSize).toInt
      logInfo(s"Computing $numClusters fine clusters on a sample of $sampleSize items.")

      val settings = FineClustering.Settings(
        numClusters,
        spherical,
        getSeed,
        getMaxIter,
        getTol,
        getTwoLevelThreshold
      )
      val initial    = FineClustering.fit(dataset.sparkSession, sample, settings)
      val candidates = Centroids(splitOversized(sample, initial, sampleSize, partitions, spherical))

      logInfo(s"Assigning $numItems items to ${candidates.numClusters} fine clusters.")
      val candidateIndex = buildIndex(candidates)
      val candidatePairs = countPairs(vectors, candidateIndex)
      val candidateSizes = sizes(candidatePairs, candidates.numClusters)

      val kept = candidateSizes.indices.filter(candidateSizes(_) > 0).toArray
      if (kept.length < partitions) {
        throw new IllegalArgumentException(
          s"Found only ${kept.length} fine clusters, fewer than the $partitions partitions. " +
            "Use fewer partitions or a larger sample."
        )
      }

      val (centroids, centroidIndex, pairCounts) =
        if (kept.length == candidates.numClusters) (candidates, candidateIndex, candidatePairs)
        else {
          logInfo(
            s"Dropping ${candidates.numClusters - kept.length} fine clusters without items and assigning " +
              s"$numItems items to the remaining ${kept.length}."
          )
          val keptCentroids = Centroids(kept.map(candidates.centroid).toSeq)
          val keptIndex     = buildIndex(keptCentroids)
          (keptCentroids, keptIndex, countPairs(vectors, keptIndex))
        }
      val clusterSizes = sizes(pairCounts, centroids.numClusters)

      val graph    = WeightedGraph.fromPairs(clusterSizes, pairCounts.filter { case ((_, second), _) => second >= 0 })
      val average  = clusterSizes.sum.toDouble / partitions
      val capacity = math.ceil((1.0 + getBalanceTolerance) * average).toLong
      val minLoad  = math.max(1L, math.floor((1.0 - getBalanceTolerance) * average).toLong)

      val clusterPartitions = Packing.pack(
        centroids,
        graph,
        partitions,
        minLoad,
        capacity,
        getMaxRefinementPasses,
        getSeed
      )

      val loads    = Packing.loads(clusterSizes, clusterPartitions, partitions)
      val largest  = Packing.maxLoad(loads)
      val smallest = Packing.minLoad(loads)
      logInfo(
        s"Packed ${centroids.numClusters} clusters into $partitions partitions of $minLoad to $capacity items, " +
          s"smallest partition $smallest items, largest partition $largest items, " +
          s"edge cut ${graph.edgeCut(clusterPartitions)}."
      )
      if (largest > capacity) {
        logWarning(s"The largest partition has $largest items, which exceeds the capacity of $capacity.")
      }
      if (smallest < minLoad) {
        logWarning(s"The smallest partition has $smallest items, which is below the minimum of $minLoad.")
      }

      val model = new BalancedPartitionerModel(
        uid,
        partitions,
        new SharedCentroidIndex(centroidIndex),
        clusterPartitions,
        clusterSizes
      )
      copyValues(model).setParent(this)
    } finally {
      sample.unpersist()
    }
  }

  override def transformSchema(schema: StructType): StructType =
    addColumn(schema, getQueryPartitionsCol, ArrayType(IntegerType, containsNull = false))

  override def copy(extra: ParamMap): BalancedPartitioner = defaultCopy(extra)

  private def buildIndex(centroids: Centroids): Index[Int, Array[Double], CentroidItem, Double] = {
    val approximate = centroids.numClusters > getCentroidIndexThreshold
    logInfo(
      s"Building ${if (approximate) "an HNSW" else "a brute force"} index over ${centroids.numClusters} " +
        "fine cluster centroids."
    )
    CentroidIndex(centroids, approximate)
  }

  private def splitOversized(
      sample: RDD[Array[Double]],
      initial: Seq[Array[Double]],
      sampleSize: Long,
      partitions: Int,
      spherical: Boolean
  ): Seq[Array[Double]] = {
    val maxSize            = math.max(1.0, sampleSize.toDouble / (getSplitFactor.toLong * partitions))
    val broadcastCentroids = sample.sparkContext.broadcast(Centroids(initial))

    try {
      val sampleCounts = sample.map(v => broadcastCentroids.value.nearest(v)).countByValue()
      val oversized    = sampleCounts.filter { case (_, count) => count > maxSize }

      if (oversized.isEmpty) {
        initial
      } else {
        logInfo(s"Splitting ${oversized.size} fine clusters that are larger than the split threshold.")

        val maxMembers      = 2000.0
        val keepProbability = oversized.map { case (cluster, count) => cluster -> math.min(1.0, maxMembers / count) }
        val seed            = getSeed

        val members = sample
          .mapPartitionsWithIndex { (index, it) =>
            val random = new Random(seed + index)
            it.flatMap { v =>
              val cluster = broadcastCentroids.value.nearest(v)
              keepProbability.get(cluster).filter(random.nextDouble() < _).map(_ => cluster -> v)
            }
          }
          .collect()
          .groupBy { case (cluster, _) => cluster }

        val random = new Random(seed)
        val result = mutable.ArrayBuffer(initial: _*)
        members.toSeq.sortBy { case (cluster, _) => cluster }.foreach { case (cluster, clusterMembers) =>
          val children = Splitting.split(
            initial(cluster),
            clusterMembers.map { case (_, v) => v }.toIndexedSeq,
            oversized(cluster).toDouble,
            maxSize,
            spherical,
            random
          )
          children.zipWithIndex.foreach {
            case (child, 0) => result(cluster) = child
            case (child, _) => result += child
          }
        }
        result.toSeq
      }
    } finally {
      broadcastCentroids.destroy()
    }
  }

  private def countPairs(
      vectors: RDD[Array[Double]],
      index: Index[Int, Array[Double], CentroidItem, Double]
  ): Array[((Int, Int), Long)] = {
    val broadcastIndex = vectors.sparkContext.broadcast(index)
    try {
      vectors
        .mapPartitions { it =>
          val counts = mutable.HashMap.empty[(Int, Int), Long]
          it.foreach { v =>
            val pair = broadcastIndex.value.findNearest(v, 2).map(_.item().id) match {
              case Seq(first, second) => (first, second)
              case Seq(first)         => (first, -1)
              case _                  => throw new IllegalStateException("The centroid index is empty.")
            }
            counts.update(pair, counts.getOrElse(pair, 0L) + 1L)
          }
          counts.iterator
        }
        .reduceByKey(_ + _)
        .collect()
    } finally {
      broadcastIndex.destroy()
    }
  }

  private def sizes(pairCounts: Array[((Int, Int), Long)], numClusters: Int): Array[Long] = {
    val result = new Array[Long](numClusters)
    pairCounts.foreach { case ((first, _), count) => result(first) += count }
    result
  }
}

/** Model fitted by [[BalancedPartitioner]]. Its `transform` adds a column, set with `queryPartitionsCol`, with the
  * partitions to search for each row, nearest first, and a column, set with `partitionCol`, with the nearest of them,
  * which is the partition of the row when it is an item.
  *
  * The model broadcasts an index of the centroids of its clusters. Call `close`, or close the pipeline model with
  * [[com.github.jelmerk.spark.util.PipelineModels.closeable PipelineModels.closeable]], when it is no longer needed.
  *
  * @param uid
  *   identifier
  * @param numPartitions
  *   number of partitions
  */
@Since("2.1.0")
class BalancedPartitionerModel private[partitioning] (
    override val uid: String,
    val numPartitions: Int,
    private[partitioning] val sharedIndex: SharedCentroidIndex,
    private[partitioning] val clusterPartitions: Array[Int],
    private[partitioning] val clusterSizes: Array[Long]
) extends Model[BalancedPartitionerModel]
    with BalancedPartitionerModelParams
    with MLWritable
    with AutoCloseable {

  /** @group setParam */
  @Since("2.1.0")
  def setFeaturesCol(value: String): this.type = set(featuresCol, value)

  /** @group setParam */
  @Since("2.1.0")
  def setPartitionCol(value: String): this.type = set(partitionCol, value)

  /** @group setParam */
  @Since("2.1.0")
  def setQueryPartitionsCol(value: String): this.type = set(queryPartitionsCol, value)

  /** @group setParam */
  @Since("2.1.0")
  def setProbeStrategy(value: String): this.type = set(probeStrategy, value)

  /** @group setParam */
  @Since("2.1.0")
  def setNumProbe(value: Int): this.type = set(numProbe, value)

  /** @group setParam */
  @Since("2.1.0")
  def setMinProbe(value: Int): this.type = set(minProbe, value)

  /** @group setParam */
  @Since("2.1.0")
  def setMaxProbe(value: Int): this.type = set(maxProbe, value)

  /** @group setParam */
  @Since("2.1.0")
  def setProbeEpsilon(value: Double): this.type = set(probeEpsilon, value)

  private[partitioning] def centroidIndex: Index[Int, Array[Double], CentroidItem, Double] = sharedIndex.index

  /** Adds a column with the partitions to search for each row, nearest first, and a column with the nearest of them,
    * which is the partition of the row when it is an item.
    *
    * @param dataset
    *   the items or queries
    * @return
    *   the rows with a column named by `queryPartitionsCol` and a column named by `partitionCol`
    */
  override def transform(dataset: Dataset[_]): DataFrame = {
    transformSchema(dataset.schema, logging = true)
    if (getProbeStrategy == Routing.Adaptive && getMinProbe > getMaxProbe) {
      throw new IllegalArgumentException(s"minProbe ($getMinProbe) must not exceed maxProbe ($getMaxProbe).")
    }

    val index             = sharedIndex.broadcast
    val partitions        = clusterPartitions
    val reachable         = partitions.distinct.length
    val spherical         = isSpherical
    val strategy          = getProbeStrategy
    val (probe, min, max) =
      (math.min(getNumProbe, reachable), math.min(getMinProbe, reachable), math.min(getMaxProbe, reachable))
    val epsilon = getProbeEpsilon

    val featuresType = dataset.schema(getFeaturesCol).dataType
    val route        = VectorExtraction.vectorUdf(featuresType, getFeaturesCol, sharedIndex.dimensions) { vector =>
      val query   = if (spherical) Centroids.normalize(vector) else vector
      val centers = index.value

      def nearest(searched: Index[Int, Array[Double], CentroidItem, Double], k: Int) = {
        val results = searched.findNearest(query, k)
        (results.map(_.item().id).toArray, results.map(_.distance()).toArray)
      }

      Routing
        .route(
          k => nearest(centers, k),
          () => nearest(CentroidIndex.exact(centers), centers.size),
          centers.size,
          partitions,
          strategy,
          probe,
          min,
          max,
          epsilon
        )
        .toSeq
    }

    val nearestPartition = udf { partitions: Seq[Int] =>
      partitions.headOption.getOrElse(throw new IllegalStateException("The centroid index is empty."))
    }.asNonNullable()

    dataset
      .withColumn(getQueryPartitionsCol, route.asNonNullable()(col(getFeaturesCol)))
      .withColumn(getPartitionCol, nearestPartition(col(getQueryPartitionsCol)))
  }

  override def transformSchema(schema: StructType): StructType =
    addColumn(
      addColumn(schema, getQueryPartitionsCol, ArrayType(IntegerType, containsNull = false)),
      getPartitionCol,
      IntegerType
    )

  /** Returns the number of items and fine clusters in each partition, as counted when the partitioner was fitted. */
  @Since("2.1.0")
  def partitionSizes(): DataFrame = {
    val numItems    = Packing.loads(clusterSizes, clusterPartitions, numPartitions)
    val numClusters = Packing.loads(Array.fill(clusterPartitions.length)(1L), clusterPartitions, numPartitions)
    val rows        = (0 until numPartitions).map(p => Row(p, numItems(p), numClusters(p).toInt))
    val schema      = new StructType()
      .add("partition", IntegerType, nullable = false)
      .add("numItems", LongType, nullable = false)
      .add("numClusters", IntegerType, nullable = false)
    val spark = SparkSession.active
    spark.createDataFrame(spark.sparkContext.parallelize(rows, 1), schema)
  }

  override def copy(extra: ParamMap): BalancedPartitionerModel = {
    val copied = new BalancedPartitionerModel(uid, numPartitions, sharedIndex, clusterPartitions, clusterSizes)
    copyValues(copied, extra).setParent(parent)
  }

  /** Releases the broadcast of the centroid index shared by this model and its copies. Using any of them afterwards
    * broadcasts the index again.
    */
  override def close(): Unit = sharedIndex.close()

  override def write: MLWriter = new BalancedPartitionerModel.BalancedPartitionerModelWriter(this)

  private[partitioning] def setParamFromJson(name: String, json: String): Unit = {
    val param = getParam(name).asInstanceOf[Param[Any]]
    set(param, param.jsonDecode(json))
  }

  private[partitioning] def setDefaultFromJson(name: String, json: String): Unit = {
    val param = getParam(name).asInstanceOf[Param[Any]]
    setDefault(param, param.jsonDecode(json))
  }
}

private[partitioning] final case class ClusterData(cluster: Int, partition: Int, size: Long, centroid: Array[Double])

/** Companion class for BalancedPartitionerModel. */
@Since("2.1.0")
object BalancedPartitionerModel extends MLReadable[BalancedPartitionerModel] {

  private implicit val format: Formats = DefaultFormats.withLong

  private final case class Metadata(
      `class`: String,
      timestamp: Long,
      sparkVersion: String,
      uid: String,
      numPartitions: Int,
      paramMap: Map[String, String],
      defaultParamMap: Map[String, String]
  )

  private val IndexFile = "centroid-index"

  override def read: MLReader[BalancedPartitionerModel] = new BalancedPartitionerModelReader

  private def encode(param: Param[_], value: Any): String = param.asInstanceOf[Param[Any]].jsonEncode(value)

  private[partitioning] class BalancedPartitionerModelWriter(instance: BalancedPartitionerModel) extends MLWriter {

    override protected def saveImpl(path: String): Unit = {
      val metadata = Metadata(
        `class` = instance.getClass.getName,
        timestamp = System.currentTimeMillis(),
        sparkVersion = sc.version,
        uid = instance.uid,
        numPartitions = instance.numPartitions,
        paramMap = instance.params.filter(instance.isSet).map(p => p.name -> encode(p, instance.getOrDefault(p))).toMap,
        defaultParamMap = instance.params.flatMap(p => instance.getDefault(p).map(v => p.name -> encode(p, v))).toMap
      )

      val metadataPath = new Path(path, "metadata")
      val fs           = metadataPath.getFileSystem(sc.hadoopConfiguration)
      val out          = fs.create(new Path(metadataPath, "part-00000"))
      try {
        out.write(Serialization.write(metadata).getBytes(StandardCharsets.UTF_8))
      } finally {
        out.close()
      }
      fs.create(new Path(metadataPath, "_SUCCESS")).close()

      val spark = sparkSession
      import spark.implicits._

      val clusters = instance.clusterPartitions.indices.map { c =>
        ClusterData(
          c,
          instance.clusterPartitions(c),
          instance.clusterSizes(c),
          instance.centroidIndex(c).vector
        )
      }
      clusters.toDS().repartition(1).write.parquet(new Path(path, "data").toString)

      val indexOut = fs.create(new Path(path, IndexFile))
      try {
        instance.centroidIndex.save(indexOut)
      } finally {
        indexOut.close()
      }
    }
  }

  private class BalancedPartitionerModelReader extends MLReader[BalancedPartitionerModel] {

    override def load(path: String): BalancedPartitionerModel = {
      val spark = sparkSession
      import spark.implicits._

      val metadata =
        Serialization.read[Metadata](spark.read.text(new Path(path, "metadata").toString).first().getString(0))

      val clusters = spark.read
        .parquet(new Path(path, "data").toString)
        .as[ClusterData]
        .collect()
        .sortBy(_.cluster)

      val model = new BalancedPartitionerModel(
        metadata.uid,
        metadata.numPartitions,
        new SharedCentroidIndex(readIndex(new Path(path, IndexFile))),
        clusters.map(_.partition),
        clusters.map(_.size)
      )
      metadata.defaultParamMap.foreach { case (name, json) => model.setDefaultFromJson(name, json) }
      metadata.paramMap.foreach { case (name, json) => model.setParamFromJson(name, json) }
      model
    }

    private def readIndex(indexPath: Path): Index[Int, Array[Double], CentroidItem, Double] = {
      val in = indexPath.getFileSystem(sc.hadoopConfiguration).open(indexPath)
      try {
        Index.loadFromInputStream[Int, Array[Double], CentroidItem, Double](in)
      } finally {
        in.close()
      }
    }
  }
}
