package com.github.jelmerk.spark.quantization

import org.apache.spark.sql.types.{Metadata, MetadataBuilder}

/** Identifies the quantizer model that produced a column of codes.
  *
  * @param quantizerType
  *   type of quantizer, for example `sq8`
  * @param fingerprint
  *   fingerprint of the quantizer model, the same for models that encode vectors the same way
  * @param dimensions
  *   number of dimensions of the vectors the codes were made from
  */
private[spark] final case class QuantizerMetadata(quantizerType: String, fingerprint: String, dimensions: Int) {

  /** Returns column metadata that holds this quantizer metadata. */
  def toMetadata: Metadata = new MetadataBuilder()
    .putMetadata(
      QuantizerMetadata.Key,
      new MetadataBuilder()
        .putString("type", quantizerType)
        .putString("fingerprint", fingerprint)
        .putLong("dimensions", dimensions.toLong)
        .build()
    )
    .build()
}

private[spark] object QuantizerTypes {
  val Sq8 = "sq8"
}

private[spark] object QuantizerMetadata {

  val Key = "quantizer"

  /** Reads the quantizer metadata from column metadata, if present. */
  def fromMetadata(metadata: Metadata): Option[QuantizerMetadata] =
    if (metadata.contains(Key)) {
      val quantizer = metadata.getMetadata(Key)
      Some(
        QuantizerMetadata(
          quantizer.getString("type"),
          quantizer.getString("fingerprint"),
          quantizer.getLong("dimensions").toInt
        )
      )
    } else None
}
