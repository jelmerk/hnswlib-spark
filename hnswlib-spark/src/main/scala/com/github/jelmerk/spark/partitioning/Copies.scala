package com.github.jelmerk.spark.partitioning

import com.github.jelmerk.hnswlib.scala.Index

/** Chooses which items near the boundary of their partition are also stored in a neighboring partition.
  *
  * The candidate of an item is the cluster, among its nearest clusters in other partitions, with the lowest SOAR loss
  * (Sun et al. 2023): the squared distance from the item to the cluster plus the squared projection of that offset onto
  * the item's offset from its own cluster. This prefers clusters that lie in a different direction than the item's own
  * cluster. The item is copied to the partition of its candidate when the distance to the candidate is at most a
  * threshold times the distance to its own cluster.
  */
private[partitioning] object Copies {

  private val Candidates = 16
  private val BinGrowth  = 1.001
  private val MaxRatio   = 10.0

  /** Thresholds on the distance ratio for copying an item into each partition, and the number of copies each partition
    * then receives.
    */
  final case class Plan(thresholds: Array[Double], numCopies: Array[Long])

  /** The bin of a distance ratio. Bin b holds the ratios above `binEdge(b - 1)` up to `binEdge(b)`, and bin 0 the
    * ratios up to 1. Ratios above 10 are never copied and have no bin.
    */
  def bin(ratio: Double): Option[Int] =
    if (ratio.isNaN || ratio > MaxRatio) None
    else if (ratio <= 1.0) Some(0)
    else Some(math.ceil(math.log(ratio) / math.log(BinGrowth)).toInt)

  def binEdge(bin: Int): Double = math.pow(BinGrowth, bin)

  /** The partition of the item's own cluster, and the partition of its candidate with the ratio of the distance to the
    * candidate and the distance to its own cluster. There is no candidate when none of the nearest clusters is in
    * another partition.
    */
  def candidate(
      index: Index[Int, Array[Double], CentroidItem, Double],
      clusterPartitions: Array[Int],
      item: Array[Double]
  ): (Int, Option[(Int, Double)]) = {
    val results = index.findNearest(item, Candidates)
    val nearest = results.headOption.getOrElse(throw new IllegalStateException("The centroid index is empty."))

    val ownPartition  = clusterPartitions(nearest.item().id)
    val ownDistance   = nearest.distance()
    val residual      = subtract(item, nearest.item().vector)
    val residualNorm2 = Centroids.dot(residual, residual)

    val best = results
      .filter(result => clusterPartitions(result.item().id) != ownPartition)
      .map { result =>
        val projection = if (residualNorm2 > 0.0) Centroids.dot(residual, subtract(item, result.item().vector)) else 0.0
        val loss       =
          result.distance() * result.distance() + (if (residualNorm2 > 0.0) projection * projection / residualNorm2
                                                   else 0.0)
        result -> loss
      }
      .reduceOption((a, b) => if (b._2 < a._2) b else a)

    val copy = best.map { case (result, _) =>
      val ratio = if (ownDistance > 0.0) result.distance() / ownDistance else Double.PositiveInfinity
      clusterPartitions(result.item().id) -> ratio
    }
    (ownPartition, copy)
  }

  /** Chooses thresholds so that about `copyFactor - 1` times the number of items are copied, without letting any
    * partition grow beyond the capacity.
    *
    * @param candidates
    *   candidates, each with the number of items that have it
    * @param baseLoads
    *   the number of items in each partition without copies
    * @param numItems
    *   the total number of items
    * @param copyFactor
    *   the number of items stored, copies included, divided by the number of items
    * @param capacity
    *   the maximum number of items, copies included, in a partition
    */
  def plan(
      candidates: Seq[(Option[(Int, Double)], Double)],
      baseLoads: Array[Long],
      numItems: Long,
      copyFactor: Double,
      capacity: Long
  ): Plan = {
    val numPartitions = baseLoads.length
    val wanted        = math.round((copyFactor - 1.0) * numItems).toDouble
    val copies        = candidates
      .collect { case (Some((partition, ratio)), weight) if !ratio.isInfinite => (partition, ratio, weight) }
      .sortBy { case (_, ratio, _) => ratio }
      .toIndexedSeq

    if (wanted <= 0.0 || copies.isEmpty) Plan(Array.fill(numPartitions)(0.0), new Array[Long](numPartitions))
    else {
      val globalLimit = limit(copies.map { case (_, ratio, weight) => (ratio, weight) }, wanted)
      val byPartition = copies.groupBy { case (partition, _, _) => partition }
      val thresholds  = new Array[Double](numPartitions)
      val numCopies   = new Array[Long](numPartitions)

      (0 until numPartitions).foreach { p =>
        val toPartition = byPartition
          .getOrElse(p, IndexedSeq.empty)
          .collect { case (_, ratio, weight) if ratio <= globalLimit => (ratio, weight) }
        val allowed = math.max(0L, capacity - baseLoads(p)).toDouble
        thresholds(p) =
          if (toPartition.map(_._2).sum <= allowed) globalLimit else limit(toPartition, allowed, fill = false)
        numCopies(p) = math.round(toPartition.collect {
          case (ratio, weight) if ratio <= thresholds(p) => weight
        }.sum)
      }
      Plan(thresholds, numCopies)
    }
  }

  /** The largest ratio such that the weights of the ratios up to it add up to the target, from ratios in ascending
    * order. When the weights reach the target only partially within a ratio, that ratio is included when `fill` is true
    * and excluded otherwise. When `fill` is false and not even the first ratio fits, the limit is 0.
    */
  private def limit(ratios: IndexedSeq[(Double, Double)], target: Double, fill: Boolean = true): Double = {
    var cumulative = 0.0
    var result     = 0.0
    var i          = 0
    var done       = false
    while (i < ratios.length && !done) {
      val (ratio, weight) = ratios(i)
      if (cumulative + weight <= target || (fill && cumulative < target)) {
        cumulative += weight
        result = ratio
      } else {
        done = true
      }
      i += 1
    }
    result
  }

  private def subtract(a: Array[Double], b: Array[Double]): Array[Double] = {
    val result = new Array[Double](a.length)
    var i      = 0
    while (i < a.length) {
      result(i) = a(i) - b(i)
      i += 1
    }
    result
  }
}
