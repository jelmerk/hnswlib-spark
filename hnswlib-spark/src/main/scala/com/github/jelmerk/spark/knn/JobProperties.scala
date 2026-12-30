package com.github.jelmerk.spark.knn

/** Keys of the local properties that `SparkContext.setJobGroup` sets. */
private[knn] object JobProperties {

  val JobGroupId: String = "spark.jobGroup.id"

  val JobDescription: String = "spark.job.description"

  val JobInterruptOnCancel: String = "spark.job.interruptOnCancel"
}
