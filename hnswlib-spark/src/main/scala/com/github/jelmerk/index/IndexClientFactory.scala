package com.github.jelmerk.index

import java.net.InetSocketAddress
import java.util.concurrent.{Executors, LinkedBlockingQueue, TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}

import scala.collection.{mutable, Seq}
import scala.concurrent.{Await, Future}
import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.duration._
import scala.util.{Random, Try}
import scala.util.control.NonFatal

import com.github.jelmerk.auth.TransportSecurity
import com.github.jelmerk.auth.grpc.{BearerTokenAuth, TlsTransport}
import com.github.jelmerk.registration.PartitionAndReplica
import com.github.jelmerk.spark.knn.Codec
import io.grpc.ManagedChannel
import io.grpc.netty.NettyChannelBuilder
import io.grpc.stub.StreamObserver
import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.expressions.GenericRow

final case class PartitionSummary(
    partition: Int,
    size: Int,
    ramBytesUsed: Long,
    numSearches: Long,
    searchMillis: Long,
    hosts: Seq[String]
)

class IndexClient[TId, TVector, TDistance](
    indexAddresses: Map[PartitionAndReplica, InetSocketAddress],
    vectorConverter: (String, Row) => Vector,
    idCodec: Codec[TId, Id],
    distanceCodec: Codec[TDistance, Distance],
    security: TransportSecurity,
    keepAliveTime: FiniteDuration = 30.seconds,
    keepAliveTimeout: FiniteDuration = 20.seconds
)(implicit distanceOrdering: Ordering[TDistance]) {

  private val random = new Random()

  private val (
    channels: Seq[ManagedChannel],
    grpcClients: Seq[(PartitionAndReplica, IndexServiceGrpc.IndexServiceStub)]
  ) = indexAddresses.toSeq.map { case (key, address) =>
    val channel = TlsTransport
      .configureChannel(NettyChannelBuilder.forAddress(address), security.tls)
      .keepAliveTime(keepAliveTime.toMillis, TimeUnit.MILLISECONDS)
      .keepAliveTimeout(keepAliveTimeout.toMillis, TimeUnit.MILLISECONDS)
      .build()

    (channel, (key, IndexServiceGrpc.stub(channel).withCallCredentials(BearerTokenAuth.credentials(security.token))))
  }.unzip

  private val partitionClients: IndexedSeq[IndexedSeq[IndexServiceGrpc.IndexServiceStub]] = grpcClients
    .groupBy(_._1.partitionNum)
    .map { case (partition, it) => partition -> it.map(_._2).toIndexedSeq }
    .toIndexedSeq
    .sortBy(_._1)
    .map(_._2)

  private val threadPool = Executors.newFixedThreadPool(1)

  def search(
      vectorColumn: String,
      queryPartitionsColumn: Option[String],
      batch: Seq[Row],
      k: Int
  ): Iterator[Row] = {

    val partitionsPerQuery = batch.map(row => queryPartitionsColumn.map(queryPartitions(_, row)))

    val queries = partitionsPerQuery.zip(batch).map { case (partitions, row) =>
      partitions -> vectorConverter(vectorColumn, row)
    }

    // pick a random replica for every partition
    val randomClients = partitionClients.map { clients => clients(random.nextInt(clients.size)) }

    val (requestObservers, responseIterators) = randomClients.map { client =>
      val responseStreamObserver = new StreamObserverAdapter[SearchResponse]()
      val requestStreamObserver  = client.search(responseStreamObserver)

      (requestStreamObserver, responseStreamObserver)
    }.unzip

    threadPool.submit(new Runnable {
      override def run(): Unit = try {
        val queriesIterator = queries.iterator

        for {
          (queryPartitions, vector)     <- queriesIterator
          last                           = !queriesIterator.hasNext
          (observer, observerPartition) <- requestObservers.zipWithIndex
        } {
          if (queryPartitions.fold(true)(_.contains(observerPartition))) {
            val request = SearchRequest(Some(vector), k)
            observer.onNext(request)
          }
          if (last) {
            observer.onCompleted()
          }
        }
      } catch {
        case NonFatal(t) =>
          requestObservers.foreach(observer => Try(observer.onError(t)))
          responseIterators.foreach(_.onError(t))
      }
    })

    new ResultsIterator(partitionsPerQuery.iterator.zip(batch.iterator), responseIterators, k)
  }

  private def queryPartitions(column: String, row: Row): Seq[Int] = {
    if (row.isNullAt(row.fieldIndex(column))) {
      throw new IllegalArgumentException(s"Query partitions column $column is null.")
    }

    val partitions = row.getAs[Seq[Int]](column)

    partitions.find(partition => partition < 0 || partition >= partitionClients.size).foreach { partition =>
      throw new IllegalArgumentException(
        s"Query partition $partition in column $column is out of range, " +
          s"it must be between 0 and ${partitionClients.size - 1}."
      )
    }

    partitions
  }

  def saveIndex(path: String): Unit = {
    val futures = partitionClients.zipWithIndex.flatMap { case (clients, partition) =>
      // only the primary replica saves the index
      clients.headOption.map { client =>
        val request = SaveIndexRequest(s"$path/$partition")
        client.saveIndex(request)
      }
    }

    Await.result(Future.sequence(futures), Duration.Inf)
  }

  def partitionSummaries(): Seq[PartitionSummary] = {
    val futures = partitionClients.zipWithIndex.collect {
      case (clients, partition) if clients.nonEmpty =>
        Future.sequence(clients.map(_.summary(SummaryRequest()))).map { responses =>
          val hosts = indexAddresses.toList.collect {
            case (PartitionAndReplica(id, _), addr) if partition == id => s"${addr.getHostName}:${addr.getPort}"
          }
          val primary = responses.headOption.getOrElse(SummaryResponse())
          PartitionSummary(
            partition,
            primary.size,
            primary.ramBytesUsed,
            responses.map(_.numSearches).sum,
            TimeUnit.NANOSECONDS.toMillis(responses.map(_.searchNanos).sum),
            hosts
          )
        }
    }
    Await.result(Future.sequence(futures), Duration.Inf)
  }

  def shutdown(): Unit = {
    channels.foreach(_.shutdown())
    threadPool.shutdown()
  }

  private class StreamObserverAdapter[T] extends StreamObserver[T] with Iterator[T] {

    private val queue   = new LinkedBlockingQueue[Either[Throwable, T]]
    private val counter = new AtomicInteger()
    private val done    = new AtomicBoolean(false)

    // ======================================== StreamObserver ========================================

    override def onNext(value: T): Unit = {
      queue.add(Right(value))
      counter.incrementAndGet()
    }

    override def onError(t: Throwable): Unit = {
      queue.add(Left(t))
      done.set(true)
    }

    override def onCompleted(): Unit = {
      queue.add(Left(new IllegalStateException("Search stream completed before all results were received.")))
      done.set(true)
    }

    // ========================================== Iterator ==========================================

    // Technically this is incorrect because it never completes but because ResultsIterator orchestrates everything
    // this should not be an issue
    override def hasNext: Boolean = !done.get()

    override def next(): T = queue.take() match {
      case Right(value) => value
      case Left(t)      => throw t
    }
  }

  private class ResultsIterator(
      iterator: Iterator[(Option[Seq[Int]], Row)],
      partitionIterators: IndexedSeq[StreamObserverAdapter[SearchResponse]],
      k: Int
  ) extends Iterator[Row] {

    override def hasNext: Boolean = iterator.hasNext

    override def next(): Row = {
      val (partitions, row) = iterator.next()

      val responses = partitions match {
        case Some(parts) => parts.distinct.map(partitionIterators.apply).map(_.next())
        case _           => partitionIterators.map(_.next())
      }

      val allResults = for {
        response <- responses
        result   <- response.results
      } yield idCodec.decode(result.getId) -> distanceCodec.decode(result.getDistance)

      val results = IndexClient.topK(allResults, k).map { case (id, distance) => Row(id, distance) }

      val n      = row.length
      val values = Array.ofDim[Any](n + 1)
      var i      = 0
      while (i < n) {
        values.update(i, row.get(i))
        i += 1
      }
      values.update(i, results)

      new GenericRow(values)
    }
  }
}

private[index] object IndexClient {

  def topK[TId, TDistance](allResults: Seq[(TId, TDistance)], k: Int)(implicit
      distanceOrdering: Ordering[TDistance]
  ): Seq[(TId, TDistance)] = {
    val closest = mutable.HashMap.empty[TId, TDistance]
    allResults.foreach { case (id, distance) =>
      if (closest.get(id).forall(distanceOrdering.lt(distance, _))) closest.update(id, distance)
    }

    val byDistance = distanceOrdering.on[(TId, TDistance)](_._2)
    val pq         = mutable.PriorityQueue[(TId, TDistance)]()(byDistance)
    closest.foreach { case (id, distance) =>
      if (pq.size < k) pq.enqueue((id, distance))
      else
        pq.headOption.foreach { case (_, biggestDistance) =>
          if (distanceOrdering.lt(distance, biggestDistance)) {
            pq.dequeue()
            pq.enqueue((id, distance))
          }
        }
    }
    pq.toList.sorted(byDistance)
  }
}

class IndexClientFactory[TId, TVector, TDistance](
    vectorConverter: (String, Row) => Vector,
    idCodec: Codec[TId, Id],
    distanceCodec: Codec[TDistance, Distance]
)(implicit distanceOrdering: Ordering[TDistance])
    extends Serializable {

  def create(
      servers: Map[PartitionAndReplica, InetSocketAddress],
      security: TransportSecurity
  ): IndexClient[TId, TVector, TDistance] =
    new IndexClient(servers, vectorConverter, idCodec, distanceCodec, security)

}
