package com.github.jelmerk.spark.knn

import scala.concurrent.duration.FiniteDuration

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
