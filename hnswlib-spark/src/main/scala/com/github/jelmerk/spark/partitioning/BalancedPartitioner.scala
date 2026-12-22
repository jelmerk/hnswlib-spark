package com.github.jelmerk.spark.partitioning

import java.nio.charset.StandardCharsets

import scala.collection.mutable
import scala.reflect.runtime.universe.TypeTag
import scala.util.Random

import com.github.jelmerk.hnswlib.scala.Index
import org.apache.hadoop.fs.Path
import org.apache.spark.broadcast.Broadcast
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

  /** Param for the distance function the index uses. One of `euclidean`, `cosine` or `inner-product`. `inner-product`
    * assumes vectors of unit length. Default: `cosine`
    *
    * @group param
    */
  final val distanceFunction = new Param[String](
    this,
    "distanceFunction",
    "distance function, one of euclidean, cosine or inner-product",
    ParamValidators.inArray(Array("euclidean", "cosine", "inner-product"))
  )

  /** @group getParam */
  final def getDistanceFunction: String = $(distanceFunction)

  /** Param for the name of the column the partition of an item is written to. Default: `partition`
    *
    * @group param
    */
  final val partitionCol = new Param[String](this, "partitionCol", "column name for the partition of an item")

  /** @group getParam */
  final def getPartitionCol: String = $(partitionCol)

  /** Param for the name of the column the partitions to search for a query are written to. Default: `partitions`
    *
    * @group param
    */
  final val queryPartitionsCol =
    new Param[String](this, "queryPartitionsCol", "column name for the partitions to search for a query")

  /** @group getParam */
  final def getQueryPartitionsCol: String = $(queryPartitionsCol)

  /** Param for how the partitions to search are selected. `fixed` selects the `numProbe` nearest partitions. `adaptive`
    * selects every partition whose nearest cluster is within `(1 + probeEpsilon)` times the distance to the nearest
    * cluster, at least `minProbe` and at most `maxProbe`. Default: `adaptive`
    *
    * @group param
    */
  final val probeStrategy = new Param[String](
    this,
    "probeStrategy",
    "how the partitions to search are selected, one of fixed or adaptive",
    ParamValidators.inArray(Routing.Strategies.toArray)
  )

  /** @group getParam */
  final def getProbeStrategy: String = $(probeStrategy)

  /** Param for the number of partitions to search with the `fixed` strategy. Default: 4
    *
    * @group param
    */
  final val numProbe = new IntParam(this, "numProbe", "number of partitions to search", ParamValidators.gt(0))

  /** @group getParam */
  final def getNumProbe: Int = $(numProbe)

  /** Param for the minimum number of partitions to search with the `adaptive` strategy. Default: 1
    *
    * @group param
    */
  final val minProbe =
    new IntParam(this, "minProbe", "minimum number of partitions to search", ParamValidators.gt(0))

  /** @group getParam */
  final def getMinProbe: Int = $(minProbe)

  /** Param for the maximum number of partitions to search with the `adaptive` strategy. Default: 8
    *
    * @group param
    */
  final val maxProbe =
    new IntParam(this, "maxProbe", "maximum number of partitions to search", ParamValidators.gt(0))

  /** @group getParam */
  final def getMaxProbe: Int = $(maxProbe)

  /** Param for the relative distance within which the `adaptive` strategy searches additional partitions. Default: 0.1
    *
    * @group param
    */
  final val probeEpsilon = new DoubleParam(
    this,
    "probeEpsilon",
    "relative distance within which additional partitions are searched",
    ParamValidators.gtEq(0.0)
  )

  /** @group getParam */
  final def getProbeEpsilon: Double = $(probeEpsilon)

  setDefault(
    distanceFunction   -> "cosine",
    partitionCol       -> "partition",
    queryPartitionsCol -> "partitions",
    probeStrategy      -> "adaptive",
    numProbe           -> 4,
    minProbe           -> 1,
    maxProbe           -> 8,
    probeEpsilon       -> 0.1
  )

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
  final val numPartitions = new IntParam(this, "numPartitions", "number of partitions", ParamValidators.gt(0))

  /** @group getParam */
  final def getNumPartitions: Int = $(numPartitions)

  /** Param for the number of fine clusters the partitions are built from. Default: 64 times `numPartitions`
    *
    * @group param
    */
  final val numFineClusters =
    new IntParam(this, "numFineClusters", "number of fine clusters", ParamValidators.gt(0))

  /** @group getParam */
  final def getNumFineClusters: Int = $(numFineClusters)

  /** Param for the fraction of items sampled to compute the fine clusters. Default: enough items for about 100 per
    * cluster, and at least 100000
    *
    * @group param
    */
  final val sampleFraction = new DoubleParam(
    this,
    "sampleFraction",
    "fraction of items sampled to compute the fine clusters",
    ParamValidators.inRange(0.0, 1.0, lowerInclusive = false, upperInclusive = true)
  )

  /** @group getParam */
  final def getSampleFraction: Double = $(sampleFraction)

  /** Param for how much larger or smaller than the average a partition can be. Default: 0.05
    *
    * @group param
    */
  final val balanceTolerance = new DoubleParam(
    this,
    "balanceTolerance",
    "how much larger or smaller than the average a partition can be",
    ParamValidators.gtEq(0.0)
  )

  /** @group getParam */
  final def getBalanceTolerance: Double = $(balanceTolerance)

  /** Param for the split factor. Fine clusters larger than the number of items divided by `splitFactor` times
    * `numPartitions` are split. Default: 8
    *
    * @group param
    */
  final val splitFactor = new IntParam(this, "splitFactor", "split factor", ParamValidators.gt(0))

  /** @group getParam */
  final def getSplitFactor: Int = $(splitFactor)

  /** Param for the maximum number of passes that refine the partitions after packing. 0 disables refinement. Default:
    * 10
    *
    * @group param
    */
  final val maxRefinementPasses =
    new IntParam(this, "maxRefinementPasses", "maximum number of refinement passes", ParamValidators.gtEq(0))

  /** @group getParam */
  final def getMaxRefinementPasses: Int = $(maxRefinementPasses)

  /** Param for the number of items stored, copies included, divided by the number of items. Items near the boundary of
    * their partition are also stored in a neighboring partition, so a query searching fewer partitions finds more of
    * its neighbors. 1.0 stores no copies. Default: 1.0
    *
    * @group param
    */
  final val copyFactor = new DoubleParam(
    this,
    "copyFactor",
    "number of items stored, copies included, divided by the number of items",
    ParamValidators.gtEq(1.0)
  )

  /** @group getParam */
  final def getCopyFactor: Double = $(copyFactor)

  /** Param for the number of fine clusters above which they are computed in two levels: a coarse clustering into about
    * the square root of the number of fine clusters, then a clustering within each coarse cluster. Default: 1024
    *
    * @group expertParam
    */
  final val twoLevelThreshold = new IntParam(
    this,
    "twoLevelThreshold",
    "number of fine clusters above which they are computed in two levels",
    ParamValidators.gt(0)
  )

  /** @group expertGetParam */
  final def getTwoLevelThreshold: Int = $(twoLevelThreshold)

  /** Param for the number of fine clusters above which nearest clusters are found with an HNSW index over the cluster
    * centroids. Up to it, every centroid is compared. Default: 4096
    *
    * @group expertParam
    */
  final val centroidIndexThreshold = new IntParam(
    this,
    "centroidIndexThreshold",
    "number of fine clusters above which nearest clusters are found with an HNSW index",
    ParamValidators.gt(0)
  )

  /** @group expertGetParam */
  final def getCentroidIndexThreshold: Int = $(centroidIndexThreshold)

  setDefault(
    balanceTolerance       -> 0.05,
    splitFactor            -> 8,
    maxRefinementPasses    -> 10,
    copyFactor             -> 1.0,
    twoLevelThreshold      -> 1024,
    centroidIndexThreshold -> 4096,
    maxIter                -> 20,
    tol                    -> 1e-4
  )
}

private[partitioning] object VectorExtraction {

  def extractor(dataType: DataType): Any => Array[Double] = dataType match {
    case VectorType              => { case v: Vector => v.toArray }
    case ArrayType(FloatType, _) => { case v: scala.collection.Seq[_] => v.map(_.asInstanceOf[Float].toDouble).toArray }
    case ArrayType(DoubleType, _) => { case v: scala.collection.Seq[_] => v.map(_.asInstanceOf[Double]).toArray }
    case other => throw new IllegalArgumentException(s"Unsupported vector type ${other.simpleString}.")
  }

  def vectorUdf[T: TypeTag](dataType: DataType, column: String)(f: Array[Double] => T): UserDefinedFunction = {
    def nonNull[V <: AnyRef](value: V): V =
      Option(value).getOrElse(throw new IllegalArgumentException(s"Features column $column is null."))

    dataType match {
      case VectorType               => udf((v: Vector) => f(nonNull(v).toArray))
      case ArrayType(FloatType, _)  => udf((v: Seq[Float]) => f(nonNull(v).map(_.toDouble).toArray))
      case ArrayType(DoubleType, _) => udf((v: Seq[Double]) => f(nonNull(v).toArray))
      case other => throw new IllegalArgumentException(s"Unsupported vector type ${other.simpleString}.")
    }
  }
}

/** Companion class for BalancedPartitioner. */
object BalancedPartitioner extends DefaultParamsReadable[BalancedPartitioner]

/** Assigns items to balanced partitions so that items close to each other end up in the same partition, and selects the
  * partitions to search for a query.
  *
  * Items are clustered into many fine clusters with k-means on a sample. Clusters that are too large are split. The
  * clusters are then packed into partitions of `(1 - balanceTolerance)` to `(1 + balanceTolerance)` times the average
  * size, keeping clusters whose items lie on the boundary between them in the same partition.
  *
  * @param uid
  *   identifier
  */
class BalancedPartitioner(override val uid: String)
    extends Estimator[BalancedPartitionerModel]
    with BalancedPartitionerParams
    with Logging
    with DefaultParamsWritable {

  def this() = this(Identifiable.randomUID("balanced_partitioner"))

  /** @group setParam */
  def setFeaturesCol(value: String): this.type = set(featuresCol, value)

  /** @group setParam */
  def setDistanceFunction(value: String): this.type = set(distanceFunction, value)

  /** @group setParam */
  def setPartitionCol(value: String): this.type = set(partitionCol, value)

  /** @group setParam */
  def setQueryPartitionsCol(value: String): this.type = set(queryPartitionsCol, value)

  /** @group setParam */
  def setProbeStrategy(value: String): this.type = set(probeStrategy, value)

  /** @group setParam */
  def setNumProbe(value: Int): this.type = set(numProbe, value)

  /** @group setParam */
  def setMinProbe(value: Int): this.type = set(minProbe, value)

  /** @group setParam */
  def setMaxProbe(value: Int): this.type = set(maxProbe, value)

  /** @group setParam */
  def setProbeEpsilon(value: Double): this.type = set(probeEpsilon, value)

  /** @group setParam */
  def setNumPartitions(value: Int): this.type = set(numPartitions, value)

  /** @group setParam */
  def setNumFineClusters(value: Int): this.type = set(numFineClusters, value)

  /** @group setParam */
  def setSampleFraction(value: Double): this.type = set(sampleFraction, value)

  /** @group setParam */
  def setBalanceTolerance(value: Double): this.type = set(balanceTolerance, value)

  /** @group setParam */
  def setSplitFactor(value: Int): this.type = set(splitFactor, value)

  /** @group setParam */
  def setMaxRefinementPasses(value: Int): this.type = set(maxRefinementPasses, value)

  /** @group setParam */
  def setCopyFactor(value: Double): this.type = set(copyFactor, value)

  /** @group expertSetParam */
  def setTwoLevelThreshold(value: Int): this.type = set(twoLevelThreshold, value)

  /** @group expertSetParam */
  def setCentroidIndexThreshold(value: Int): this.type = set(centroidIndexThreshold, value)

  /** @group setParam */
  def setSeed(value: Long): this.type = set(seed, value)

  /** @group setParam */
  def setMaxIter(value: Int): this.type = set(maxIter, value)

  /** @group setParam */
  def setTol(value: Double): this.type = set(tol, value)

  override def fit(dataset: Dataset[_]): BalancedPartitionerModel = {
    transformSchema(dataset.schema, logging = true)

    if (!isDefined(numPartitions)) {
      throw new IllegalArgumentException("numPartitions must be set.")
    }

    val sparkContext = dataset.sparkSession.sparkContext
    val spherical    = getDistanceFunction != "euclidean"
    val extract      = VectorExtraction.extractor(dataset.schema(getFeaturesCol).dataType)
    val column       = getFeaturesCol

    val vectors: RDD[Array[Double]] = dataset.select(col(column)).rdd.map { row =>
      if (row.isNullAt(0)) throw new IllegalArgumentException(s"Features column $column is null.")
      val vector = extract(row.get(0))
      if (spherical) Centroids.normalize(vector) else vector
    }

    val numItems = dataset.count()
    if (numItems == 0) {
      throw new IllegalArgumentException("Cannot fit a partitioner on an empty dataset.")
    }

    val partitions        = getNumPartitions
    val requestedClusters = if (isSet(numFineClusters)) getNumFineClusters else 64 * partitions
    val fraction          =
      if (isSet(sampleFraction)) getSampleFraction
      else math.min(1.0, math.max(100.0 * requestedClusters, 100000.0) / numItems)

    val sample = vectors.sample(withReplacement = false, fraction, getSeed).persist(StorageLevel.MEMORY_AND_DISK)

    try {
      val (training, calibration) =
        if (getCopyFactor > 1.0) {
          val Array(trainingPart, calibrationPart) = sample.randomSplit(Array(0.9, 0.1), getSeed)
          (trainingPart, calibrationPart)
        } else (sample, sample)

      val sampleSize = training.count()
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
      val initial   = FineClustering.fit(dataset.sparkSession, training, settings)
      val centroids = Centroids(splitOversized(training, initial, sampleSize, partitions, spherical))

      val approximate = centroids.numClusters > getCentroidIndexThreshold
      logInfo(
        s"Building ${if (approximate) "an HNSW" else "a brute force"} index over ${centroids.numClusters} " +
          "fine cluster centroids."
      )
      val centroidIndex = CentroidIndex(centroids, approximate)

      logInfo(s"Assigning $numItems items to ${centroids.numClusters} fine clusters.")
      val broadcastIndex = sparkContext.broadcast(centroidIndex)
      val pairCounts     = countPairs(vectors, broadcastIndex)

      val clusterSizes = new Array[Long](centroids.numClusters)
      pairCounts.foreach { case ((first, _), count) => clusterSizes(first) += count }

      val graph    = WeightedGraph.fromPairs(clusterSizes, pairCounts.filter { case ((_, second), _) => second >= 0 })
      val average  = clusterSizes.sum.toDouble / partitions
      val capacity = math.ceil((1.0 + getBalanceTolerance) * average).toLong
      val minLoad  = math.floor(math.max(0.0, 1.0 - getBalanceTolerance) * average).toLong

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

      val copies =
        if (getCopyFactor > 1.0) {
          val capacityWithCopies   = math.ceil((1.0 + getBalanceTolerance) * average * getCopyFactor).toLong
          val partitionsOfClusters = clusterPartitions
          val index                = broadcastIndex
          val trainingCandidates   = training
            .map(v => Copies.candidate(index.value, partitionsOfClusters, v)._2)
            .collect()
            .toSeq
          val calibrationCandidates = calibration
            .map(v => Copies.candidate(index.value, partitionsOfClusters, v)._2)
            .collect()
            .toSeq
          val unseenWeight =
            if (calibrationCandidates.isEmpty) 0.0
            else math.max(0L, clusterSizes.sum - trainingCandidates.size).toDouble / calibrationCandidates.size
          val candidates = trainingCandidates.map(_ -> 1.0) ++ calibrationCandidates.map(_ -> unseenWeight)
          val plan       = Copies.plan(candidates, loads, clusterSizes.sum, getCopyFactor, capacityWithCopies)
          logInfo(
            s"Copying an estimated ${plan.estimatedCopies.sum} items near partition boundaries into neighboring " +
              s"partitions of at most $capacityWithCopies items."
          )
          plan
        } else Copies.Plan(Array.fill(partitions)(0.0), new Array[Long](partitions))
      broadcastIndex.destroy()

      val model = new BalancedPartitionerModel(
        uid,
        partitions,
        centroidIndex,
        clusterPartitions,
        clusterSizes,
        copies
      )
      copyValues(model).setParent(this)
    } finally {
      sample.unpersist()
    }
  }

  override def transformSchema(schema: StructType): StructType = {
    validateFeatures(schema)
    schema
  }

  override def copy(extra: ParamMap): BalancedPartitioner = defaultCopy(extra)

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
      broadcastIndex: Broadcast[Index[Int, Array[Double], CentroidItem, Double]]
  ): Array[((Int, Int), Long)] =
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
}

/** Model produced by [[BalancedPartitioner]].
  *
  * @param uid
  *   identifier
  * @param numPartitions
  *   number of partitions
  */
class BalancedPartitionerModel private[partitioning] (
    override val uid: String,
    val numPartitions: Int,
    private[partitioning] val centroidIndex: Index[Int, Array[Double], CentroidItem, Double],
    private[partitioning] val clusterPartitions: Array[Int],
    private[partitioning] val clusterSizes: Array[Long],
    private[partitioning] val copies: Copies.Plan
) extends Model[BalancedPartitionerModel]
    with BalancedPartitionerModelParams
    with MLWritable {

  /** @group setParam */
  def setFeaturesCol(value: String): this.type = set(featuresCol, value)

  /** @group setParam */
  def setPartitionCol(value: String): this.type = set(partitionCol, value)

  /** @group setParam */
  def setQueryPartitionsCol(value: String): this.type = set(queryPartitionsCol, value)

  /** @group setParam */
  def setProbeStrategy(value: String): this.type = set(probeStrategy, value)

  /** @group setParam */
  def setNumProbe(value: Int): this.type = set(numProbe, value)

  /** @group setParam */
  def setMinProbe(value: Int): this.type = set(minProbe, value)

  /** @group setParam */
  def setMaxProbe(value: Int): this.type = set(maxProbe, value)

  /** @group setParam */
  def setProbeEpsilon(value: Double): this.type = set(probeEpsilon, value)

  /** Adds a column with the partitions to search for each query.
    *
    * @param dataset
    *   the queries
    * @return
    *   the queries with a column named by `queryPartitionsCol`
    */
  override def transform(dataset: Dataset[_]): DataFrame = {
    transformSchema(dataset.schema, logging = true)

    val broadcastIndex    = dataset.sparkSession.sparkContext.broadcast(centroidIndex)
    val partitions        = clusterPartitions
    val spherical         = isSpherical
    val strategy          = getProbeStrategy
    val (probe, min, max) = (getNumProbe, getMinProbe, getMaxProbe)
    val epsilon           = getProbeEpsilon

    val route = VectorExtraction.vectorUdf(dataset.schema(getFeaturesCol).dataType, getFeaturesCol) { vector =>
      val query = if (spherical) Centroids.normalize(vector) else vector
      val index = broadcastIndex.value
      Routing
        .route(
          k => {
            val results = index.findNearest(query, k)
            (results.map(_.item().id).toArray, results.map(_.distance()).toArray)
          },
          index.size,
          partitions,
          strategy,
          probe,
          min,
          max,
          epsilon
        )
        .toSeq
    }

    dataset.withColumn(getQueryPartitionsCol, route(col(getFeaturesCol)))
  }

  override def transformSchema(schema: StructType): StructType =
    addColumn(schema, getQueryPartitionsCol, ArrayType(IntegerType, containsNull = false))

  /** Adds a column with the partition of each item. An item that is also copied into a neighboring partition appears
    * once for each partition it is stored in.
    *
    * @param dataset
    *   the items
    * @return
    *   the items with a column named by `partitionCol`
    */
  def assignItems(dataset: Dataset[_]): DataFrame = {
    addColumn(dataset.schema, getPartitionCol, IntegerType)

    val broadcastIndex = dataset.sparkSession.sparkContext.broadcast(centroidIndex)
    val partitions     = clusterPartitions
    val spherical      = isSpherical
    val thresholds     = copies.thresholds
    val copiesItems    = thresholds.exists(_ > 0.0)

    val assign = VectorExtraction.vectorUdf(dataset.schema(getFeaturesCol).dataType, getFeaturesCol) { vector =>
      val item = if (spherical) Centroids.normalize(vector) else vector
      if (copiesItems) {
        Copies.candidate(broadcastIndex.value, partitions, item) match {
          case (own, Some((other, ratio))) if ratio <= thresholds(other) => Seq(own, other)
          case (own, _)                                                  => Seq(own)
        }
      } else {
        broadcastIndex.value
          .findNearest(item, 1)
          .map(result => partitions(result.item().id))
          .headOption
          .toSeq
      }
    }

    dataset.withColumn(getPartitionCol, explode(assign(col(getFeaturesCol))))
  }

  /** Returns for each partition the number of items whose nearest cluster is in it and the number of fine clusters, as
    * counted when the partitioner was fitted, and the number of copies it receives, estimated from a sample.
    */
  def partitionSizes(): DataFrame = {
    val numItems    = Packing.loads(clusterSizes, clusterPartitions, numPartitions)
    val numClusters = Packing.loads(Array.fill(clusterPartitions.length)(1L), clusterPartitions, numPartitions)
    val rows        =
      (0 until numPartitions).map(p => Row(p, numItems(p), numClusters(p).toInt, copies.estimatedCopies(p)))
    val schema = new StructType()
      .add("partition", IntegerType, nullable = false)
      .add("numItems", LongType, nullable = false)
      .add("numClusters", IntegerType, nullable = false)
      .add("numCopies", LongType, nullable = false)
    val spark = SparkSession.active
    spark.createDataFrame(spark.sparkContext.parallelize(rows, 1), schema)
  }

  override def copy(extra: ParamMap): BalancedPartitionerModel = {
    val copied =
      new BalancedPartitionerModel(uid, numPartitions, centroidIndex, clusterPartitions, clusterSizes, copies)
    copyValues(copied, extra).setParent(parent)
  }

  override def write: MLWriter = new BalancedPartitionerModel.BalancedPartitionerModelWriter(this)

  private[partitioning] def setParamFromJson(name: String, json: String): Unit = {
    val param = getParam(name).asInstanceOf[Param[Any]]
    set(param, param.jsonDecode(json))
  }

  private def isSpherical: Boolean = getDistanceFunction != "euclidean"
}

private[partitioning] final case class ClusterData(cluster: Int, partition: Int, size: Long, centroid: Array[Double])

/** Companion class for BalancedPartitionerModel. */
object BalancedPartitionerModel extends MLReadable[BalancedPartitionerModel] {

  private implicit val format: Formats = DefaultFormats.withLong

  private final case class Metadata(
      `class`: String,
      timestamp: Long,
      sparkVersion: String,
      uid: String,
      numPartitions: Int,
      copyThresholds: Seq[Double],
      estimatedCopies: Seq[Long],
      paramMap: Map[String, String]
  )

  private val IndexFile = "centroid-index"

  override def read: MLReader[BalancedPartitionerModel] = new BalancedPartitionerModelReader

  private[partitioning] class BalancedPartitionerModelWriter(instance: BalancedPartitionerModel) extends MLWriter {

    override protected def saveImpl(path: String): Unit = {
      val metadata = Metadata(
        `class` = instance.getClass.getName,
        timestamp = System.currentTimeMillis(),
        sparkVersion = sc.version,
        uid = instance.uid,
        numPartitions = instance.numPartitions,
        copyThresholds = instance.copies.thresholds.toSeq,
        estimatedCopies = instance.copies.estimatedCopies.toSeq,
        paramMap = instance.params
          .filter(instance.isSet)
          .map(param => param.name -> param.asInstanceOf[Param[Any]].jsonEncode(instance.getOrDefault(param)))
          .toMap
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
        readIndex(new Path(path, IndexFile)),
        clusters.map(_.partition),
        clusters.map(_.size),
        Copies.Plan(metadata.copyThresholds.toArray, metadata.estimatedCopies.toArray)
      )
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
