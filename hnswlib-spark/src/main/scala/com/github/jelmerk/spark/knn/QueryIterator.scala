package com.github.jelmerk.spark.knn

import java.net.InetSocketAddress

import scala.util.Try
import scala.util.control.NonFatal

import com.github.jelmerk.auth.TransportSecurity
import com.github.jelmerk.index.{IndexClient, IndexClientFactory, ResultMapper}
import com.github.jelmerk.registration.PartitionAndReplica
import org.apache.spark.sql.Row

private[knn] class QueryIterator[TId, TVector, TDistance](
    indices: Map[PartitionAndReplica, InetSocketAddress],
    indexClientFactory: IndexClientFactory[TId, TVector, TDistance],
    security: TransportSecurity,
    records: Iterator[Row],
    batchSize: Int,
    k: Int,
    vectorCol: String,
    partitionsCol: Option[String],
    identifierCol: Option[String],
    resultMapper: ResultMapper[TId, TDistance]
) extends Iterator[Row] {

  private var closed                                                     = false
  private var clientOption: Option[IndexClient[TId, TVector, TDistance]] = None

  private def client: IndexClient[TId, TVector, TDistance] = clientOption.getOrElse {
    val created = indexClientFactory.create(indices, security)
    clientOption = Some(created)
    created
  }

  private val delegate =
    records
      .grouped(batchSize)
      .flatMap(batch => client.search(vectorCol, partitionsCol, identifierCol, batch, k, resultMapper))

  override def hasNext: Boolean = !closed && delegate.hasNext

  override def next(): Row = {
    if (closed) {
      throw new IllegalStateException("Client shutdown.")
    }
    try {
      val result = delegate.next()

      if (!hasNext) {
        close()
      }
      result
    } catch {
      case NonFatal(t) =>
        close()
        throw t
    }
  }

  def close(): Unit = {
    closed = true
    clientOption.foreach(c => Try(c.shutdown()))
  }
}
