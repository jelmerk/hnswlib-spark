package com.github.jelmerk.spark.knn

import scala.concurrent.duration.{DurationLong, FiniteDuration}

import org.apache.spark.SparkConf

/** Decides how long the index servers of a model may wait for free cores before fitting or loading the model fails. */
private[knn] object ServingStartTimeout {

  /** Spark setting with a duration such as 15min or 90s. 0 waits indefinitely. */
  val settingKey: String = "spark.hnswlib.serving.startTimeout"

  /** Returns the timeout for the given Spark configuration, or None to wait indefinitely. */
  def get(conf: SparkConf): Option[FiniteDuration] = {
    val seconds = conf.getTimeAsSeconds(settingKey, "15min")
    if (seconds < 0) {
      throw new IllegalArgumentException(s"$settingKey must not be negative, but was ${conf.get(settingKey)}.")
    }
    if (seconds == 0) None else Some(seconds.seconds)
  }
}

/** Tracks whether the tasks of the stage that runs the index servers are starting. The stage is stalled when some of
  * its tasks have not started and no task has started for a while.
  */
private[knn] final class ServingStartProgress {

  private var numTasks = 0

  private var runningTasks = 0

  private var lastStartNanos: Option[Long] = None

  def stageSubmitted(stageTasks: Int, nowNanos: Long): Unit = synchronized {
    numTasks = stageTasks
    lastStartNanos = Some(nowNanos)
  }

  def taskStarted(nowNanos: Long): Unit = synchronized {
    runningTasks += 1
    lastStartNanos = Some(nowNanos)
  }

  def taskEnded(): Unit = synchronized {
    runningTasks -= 1
  }

  def total: Int = synchronized(numTasks)

  def pending: Int = synchronized {
    math.max(numTasks - runningTasks, 0)
  }

  def isStalled(timeout: FiniteDuration, nowNanos: Long): Boolean = synchronized {
    lastStartNanos.exists(started => pending > 0 && nowNanos - started >= timeout.toNanos)
  }
}
