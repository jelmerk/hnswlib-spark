package com.github.jelmerk.spark.annotation

import scala.annotation.StaticAnnotation
import scala.annotation.meta._

/** The version of hnswlib-spark in which a public class or member was added.
  *
  * @param version
  *   the version, for example "2.1.0"
  */
@param @field @getter @setter @beanGetter @beanSetter
final class Since(val version: String) extends StaticAnnotation
