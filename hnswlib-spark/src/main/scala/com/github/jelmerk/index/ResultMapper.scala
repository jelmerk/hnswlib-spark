package com.github.jelmerk.index

import scala.collection.Seq

import org.apache.spark.sql.Row

/** A neighbor of a query.
  *
  * @param label
  *   label of the neighbor, NaN when the search did not include labels
  * @param weight
  *   instance weight of the neighbor
  */
private[jelmerk] final case class Neighbor[TId, TDistance](id: TId, distance: TDistance, label: Double, weight: Double)

/** Turns the nearest neighbors of a query into the values appended to the query row. */
private[jelmerk] trait ResultMapper[TId, TDistance] extends Serializable {

  /** Whether the index servers must return the label and weight of every neighbor. */
  def includeLabels: Boolean

  /** @param neighbors
    *   the neighbors of the query, nearest first
    */
  def map(query: Row, neighbors: Seq[Neighbor[TId, TDistance]]): Seq[Any]
}

/** Appends the neighbors as an array of `(neighbor, distance)` structs. */
private[jelmerk] final class SimilarityResultMapper[TId, TDistance] extends ResultMapper[TId, TDistance] {

  override def includeLabels: Boolean = false

  override def map(query: Row, neighbors: Seq[Neighbor[TId, TDistance]]): Seq[Any] =
    Seq(neighbors.map(neighbor => Row(neighbor.id, neighbor.distance)))
}
