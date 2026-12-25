package com.github.jelmerk.index

import java.io.OutputStream
import java.net.InetSocketAddress
import java.util.concurrent.{Executor, LinkedBlockingQueue, ThreadPoolExecutor, TimeUnit}
import java.util.concurrent.atomic.LongAdder

import scala.concurrent.{ExecutionContext, Future}
import scala.jdk.CollectionConverters._
import scala.util.Try
import scala.util.control.NonFatal

import com.github.jelmerk.auth.TransportSecurity
import com.github.jelmerk.auth.grpc.{BearerTokenAuth, TlsTransport}
import com.github.jelmerk.hnswlib.scala.{Index, Item}
import com.github.jelmerk.index.IndexServiceGrpc.IndexService
import com.github.jelmerk.spark.knn.Codec
import com.github.jelmerk.spark.util.IndexFiles
import io.grpc.{ServerInterceptors, Status}
import io.grpc.netty.NettyServerBuilder
import io.grpc.stub.StreamObserver
import org.apache.commons.io.output.CountingOutputStream
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path

class DefaultIndexService[TId, TVector, TItem <: Item[TId, TVector], TDistance](
    index: Index[TId, TVector, TItem, TDistance],
    labels: Option[LabelStore[TId]],
    hadoopConfiguration: Configuration,
    vectorCodec: Codec[TVector, Vector],
    idCodec: Codec[TId, Id],
    distanceCodec: Codec[TDistance, Distance]
)(implicit
    executionContext: ExecutionContext
) extends IndexService {

  private val indexDimensions = index.headOption.map(_.dimensions)

  private val numSearches = new LongAdder()
  private val searchNanos = new LongAdder()

  override def search(responseObserver: StreamObserver[SearchResponse]): StreamObserver[SearchRequest] = {
    new StreamObserver[SearchRequest] {
      private var failed = false

      override def onNext(request: SearchRequest): Unit = if (!failed) {
        val queryDimensions = dimensions(request.getVector)

        indexDimensions.filter(_ != queryDimensions) match {
          case Some(expected) =>
            failed = true
            responseObserver.onError(
              Status.INVALID_ARGUMENT
                .withDescription(
                  s"Query vector has $queryDimensions dimensions but the index holds vectors with $expected dimensions."
                )
                .asRuntimeException()
            )
          case None if request.includeLabels && labels.isEmpty =>
            failed = true
            responseObserver.onError(
              Status.FAILED_PRECONDITION.withDescription("The index holds no labels.").asRuntimeException()
            )
          case None =>
            val started = System.nanoTime()
            val vector  = vectorCodec.decode(request.getVector)
            val nearest = index.findNearest(vector, request.k)
            searchNanos.add(System.nanoTime() - started)
            numSearches.increment()

            val labelsOption = labels.filter(_ => request.includeLabels)

            val results = nearest.map { searchResult =>
              val itemId   = searchResult.item.id
              val id       = idCodec.encode(itemId)
              val distance = distanceCodec.encode(searchResult.distance)

              labelsOption.fold(Result(Some(id), Some(distance))) { store =>
                val weight = if (store.hasWeights) Some(store.weight(itemId)) else None
                Result(Some(id), Some(distance), Some(store.label(itemId)), weight)
              }
            }

            responseObserver.onNext(SearchResponse(results))
        }
      }

      override def onError(t: Throwable): Unit = if (!failed) {
        responseObserver.onError(t)
      }

      override def onCompleted(): Unit = if (!failed) {
        responseObserver.onCompleted()
      }
    }
  }

  private def dimensions(vector: Vector): Int = vector.value match {
    case Vector.Value.FloatArrayVector(v)  => v.values.length
    case Vector.Value.DoubleArrayVector(v) => v.values.length
    case Vector.Value.DenseVector(v)       => v.values.length
    case Vector.Value.SparseVector(v)      => v.size
    case Vector.Value.QuantizedVector(v)   => v.code.size()
    case Vector.Value.Empty                => 0
  }

  override def saveIndex(request: SaveIndexRequest): Future[SaveIndexResponse] = Future {
    try {
      val indexBytes = write(request.path)(index.save)

      val labelBytes = Option(request.labelsPath).filter(_.nonEmpty).fold(0L) { labelsPath =>
        val store = labels.getOrElse(throw new IllegalStateException("The index holds no labels."))
        write(labelsPath)(store.save)
      }

      SaveIndexResponse(bytesWritten = indexBytes + labelBytes)
    } catch {
      case NonFatal(e) =>
        val causes =
          Iterator.iterate(e)(_.getCause).takeWhile(_ != null).map(t => s"${t.getClass.getName}: ${t.getMessage}")
        throw Status.INTERNAL
          .withDescription(s"Failed to save index to ${request.path}\n${causes.mkString("\ncaused by ")}")
          .withCause(e)
          .asRuntimeException()
    }
  }

  private def write(file: String)(save: OutputStream => Unit): Long = {
    val path = new Path(file)
    val out  = new CountingOutputStream(IndexFiles.fileSystem(path, hadoopConfiguration).create(path))
    try {
      save(out)
    } finally {
      out.close()
    }
    out.getByteCount
  }

  override def summary(request: SummaryRequest): Future[SummaryResponse] = {
    val ramBytesUsed = index.ramBytesUsed + labels.fold(0L)(_.ramBytesUsed)
    Future.successful(SummaryResponse(index.size, ramBytesUsed, numSearches.sum(), searchNanos.sum()))
  }
}

class IndexServer[TId, TVector, TItem <: Item[TId, TVector] with Product, TDistance](
    host: String,
    vectorCodec: Codec[TVector, Vector],
    idCodec: Codec[TId, Id],
    distanceCodec: Codec[TDistance, Distance],
    index: Index[TId, TVector, TItem, TDistance],
    labels: Option[LabelStore[TId]],
    hadoopConfig: Configuration,
    threads: Int,
    security: TransportSecurity
) {
  private val executor = new ThreadPoolExecutor(
    threads,
    threads,
    0L,
    TimeUnit.MILLISECONDS,
    new LinkedBlockingQueue[Runnable]()
  )

  private implicit val executionContext: ExecutionContext = ExecutionContext.fromExecutor(executor)

  private val queuedWork = new LinkedBlockingQueue[Runnable]()

  // Index files are saved on the thread that calls runQueuedWork, the Spark task thread, instead of a gRPC thread:
  // on Databricks dedicated compute Scala code cannot access Unity Catalog volumes from threads it starts itself, see
  // https://docs.databricks.com/aws/en/volumes/#limitations
  private val service = new DefaultIndexService(index, labels, hadoopConfig, vectorCodec, idCodec, distanceCodec)(
    ExecutionContext.fromExecutor(new Executor {
      override def execute(command: Runnable): Unit = queuedWork.put(command)
    })
  )

  // Build the gRPC server
  private val server = TlsTransport
    .configureServer(NettyServerBuilder.forAddress(new InetSocketAddress(host, 0)), security.tls)
    .permitKeepAliveTime(10, TimeUnit.SECONDS)
    .addService(
      ServerInterceptors
        .intercept(IndexServiceGrpc.bindService(service, executionContext), BearerTokenAuth.interceptor(security.token))
    )
    .build()

  def start(): InetSocketAddress = {
    server.start()
    server.getListenSockets.asScala.headOption
      .collect { case addr: InetSocketAddress =>
        addr
      }
      .getOrElse(throw new IllegalStateException)
  }

  def isTerminated: Boolean = {
    server.isTerminated
  }

  /** Waits up to `timeout` for queued work, such as saving the index, and runs it on the calling thread. */
  def runQueuedWork(timeout: Long, unit: TimeUnit): Unit =
    Option(queuedWork.poll(timeout, unit)).foreach(_.run())

  def shutdown(): Unit = {
    Try(server.shutdown())
    Try(executor.shutdown())
    Iterator.continually(queuedWork.poll()).takeWhile(_ != null).foreach(work => Try(work.run()))
  }

  def shutdownNow(): Unit = {
    Try(server.shutdownNow())
    Try(executor.shutdownNow())
  }
}

class IndexServerFactory[TId, TVector, TItem <: Item[TId, TVector] with Product, TDistance](
    vectorCodec: Codec[TVector, Vector],
    idCodec: Codec[TId, Id],
    distanceCodec: Codec[TDistance, Distance]
) extends Serializable {

  def create(
      host: String,
      index: Index[TId, TVector, TItem, TDistance],
      labels: Option[LabelStore[TId]],
      hadoopConfig: Configuration,
      threads: Int,
      security: TransportSecurity
  ): IndexServer[TId, TVector, TItem, TDistance] = {
    new IndexServer[TId, TVector, TItem, TDistance](
      host,
      vectorCodec,
      idCodec,
      distanceCodec,
      index,
      labels,
      hadoopConfig,
      threads,
      security
    )

  }
}
