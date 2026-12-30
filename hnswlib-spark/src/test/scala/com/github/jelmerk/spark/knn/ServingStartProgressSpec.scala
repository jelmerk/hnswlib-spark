package com.github.jelmerk.spark.knn

import scala.concurrent.duration.DurationInt

import org.scalatest.matchers.should.Matchers._
import org.scalatest.wordspec.AnyWordSpec

class ServingStartProgressSpec extends AnyWordSpec {

  private val timeout = 10.seconds

  private def seconds(n: Int): Long = n.seconds.toNanos

  "ServingStartProgress" should {

    "not be stalled before the stage is submitted" in {
      val progress = new ServingStartProgress
      progress.isStalled(timeout, seconds(1000)) should be(false)
    }

    "be stalled when tasks are pending and none started within the timeout" in {
      val progress = new ServingStartProgress
      progress.stageSubmitted(stageTasks = 3, nowNanos = 0)
      progress.taskStarted(seconds(1))

      progress.isStalled(timeout, seconds(10)) should be(false)
      progress.isStalled(timeout, seconds(11)) should be(true)
      progress.pending should be(2)
    }

    "restart the timeout when a task starts" in {
      val progress = new ServingStartProgress
      progress.stageSubmitted(stageTasks = 3, nowNanos = 0)
      progress.taskStarted(seconds(9))
      progress.taskStarted(seconds(18))

      progress.isStalled(timeout, seconds(27)) should be(false)
      progress.isStalled(timeout, seconds(28)) should be(true)
    }

    "not be stalled once all tasks run, however long they run" in {
      val progress = new ServingStartProgress
      progress.stageSubmitted(stageTasks = 2, nowNanos = 0)
      progress.taskStarted(seconds(1))
      progress.taskStarted(seconds(2))

      progress.isStalled(timeout, seconds(100000)) should be(false)
    }

    "count a task that ended as pending again" in {
      val progress = new ServingStartProgress
      progress.stageSubmitted(stageTasks = 2, nowNanos = 0)
      progress.taskStarted(seconds(1))
      progress.taskStarted(seconds(2))
      progress.taskEnded()

      progress.pending should be(1)
      progress.isStalled(timeout, seconds(12)) should be(true)
    }
  }
}
