package com.github.jelmerk.spark.knn

import java.net.InetSocketAddress

import scala.util.Try
import scala.util.control.NonFatal

import com.github.jelmerk.index.{IndexClient, IndexClientFactory}
import com.github.jelmerk.registration.PartitionAndReplica
import org.apache.spark.sql.Row

private[knn] class QueryIterator[TId, TVector, TDistance](
    indices: Map[PartitionAndReplica, InetSocketAddress],
    indexClientFactory: IndexClientFactory[TId, TVector, TDistance],
    records: Iterator[Row],
    batchSize: Int,
    k: Int,
    vectorCol: String,
    partitionsCol: Option[String]
) extends Iterator[Row] {

  private var failed                                                     = false
  private var clientOption: Option[IndexClient[TId, TVector, TDistance]] = None

  private def client: IndexClient[TId, TVector, TDistance] = clientOption.getOrElse {
    val created = indexClientFactory.create(indices)
    clientOption = Some(created)
    created
  }

  private val delegate =
    records
      .grouped(batchSize)
      .flatMap(batch => client.search(vectorCol, partitionsCol, batch, k))

  override def hasNext: Boolean = delegate.hasNext

  override def next(): Row = {
    if (failed) {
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
        failed = true
        throw t
    }
  }

  def close(): Unit = clientOption.foreach(c => Try(c.shutdown()))
}
