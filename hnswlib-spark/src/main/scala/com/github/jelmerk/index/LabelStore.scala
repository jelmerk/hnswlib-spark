package com.github.jelmerk.index

import java.io.{InputStream, IOException, ObjectInputStream, ObjectOutputStream, OutputStream}

import scala.reflect.ClassTag

import com.github.jelmerk.hnswlib.core.util.RamUsage
import com.github.jelmerk.hnswlib.scala.ObjectSerializer

/** The label and instance weight of every item in an index, keyed by item identifier. Items stored without a weight
  * have weight 1.
  *
  * Writes must not run concurrently with other calls. Reads may run concurrently with each other.
  */
private[jelmerk] final class LabelStore[TId] private (
    private var keys: Array[TId],
    private var occupied: Array[Boolean],
    private var labels: Array[Double],
    private var weights: Array[Double],
    private var count: Int
)(implicit idClassTag: ClassTag[TId], idSerializer: ObjectSerializer[TId])
    extends Serializable {

  def size: Int = count

  def hasWeights: Boolean = weights.nonEmpty

  def contains(id: TId): Boolean = occupied(slot(id))

  def label(id: TId): Double = labels(existingSlot(id))

  def weight(id: TId): Double = {
    val i = existingSlot(id)
    if (hasWeights) weights(i) else 1.0
  }

  /** Stores the label and weight of an item, replacing those it already has. */
  def put(id: TId, label: Double, weight: Double = 1.0): Unit = {
    if ((count + 1) * LabelStore.LoadFactorDenominator > keys.length * LabelStore.LoadFactorNumerator) {
      resize(keys.length * 2)
    }

    if (java.lang.Double.compare(weight, 1.0) != 0 && !hasWeights) {
      weights = Array.fill(keys.length)(1.0)
    }

    val i = slot(id)
    if (!occupied(i)) {
      occupied(i) = true
      keys(i) = id
      count += 1
    }
    labels(i) = label
    if (hasWeights) {
      weights(i) = weight
    }
  }

  def ramBytesUsed: Long = {
    val keyBytes = (keys: AnyRef) match {
      case objects: Array[AnyRef] =>
        RamUsage.sizeOfObjectArray(objects.length) +
        objects.iterator.filter(_ != null).map(RamUsage.sizeOfKnownObject).sum
      case primitives => RamUsage.sizeOfKnownObject(primitives)
    }
    RamUsage.shallowSizeOfInstance(getClass) + keyBytes + RamUsage.sizeOfKnownObject(occupied) +
    RamUsage.sizeOfKnownObject(labels) + RamUsage.sizeOfKnownObject(weights)
  }

  def save(out: OutputStream): Unit = {
    val objectOut = new ObjectOutputStream(out)
    objectOut.writeInt(LabelStore.FormatVersion)
    objectOut.writeBoolean(hasWeights)
    objectOut.writeInt(count)
    var i = 0
    while (i < keys.length) {
      if (occupied(i)) {
        idSerializer.write(keys(i), objectOut)
        objectOut.writeDouble(labels(i))
        if (hasWeights) objectOut.writeDouble(weights(i))
      }
      i += 1
    }
    objectOut.flush()
  }

  private def existingSlot(id: TId): Int = {
    val i = slot(id)
    if (!occupied(i)) {
      throw new NoSuchElementException(s"There is no label for item $id.")
    }
    i
  }

  private def slot(id: TId): Int = {
    val mask = keys.length - 1
    var i    = LabelStore.spread(id.##) & mask
    while (occupied(i) && keys(i) != id) {
      i = (i + 1) & mask
    }
    i
  }

  private def resize(capacity: Int): Unit = {
    val oldKeys     = keys
    val oldOccupied = occupied
    val oldLabels   = labels
    val oldWeights  = weights

    keys = new Array[TId](capacity)
    occupied = new Array[Boolean](capacity)
    labels = new Array[Double](capacity)
    weights = if (oldWeights.isEmpty) oldWeights else Array.fill(capacity)(1.0)

    var i = 0
    while (i < oldKeys.length) {
      if (oldOccupied(i)) {
        val j = slot(oldKeys(i))
        occupied(j) = true
        keys(j) = oldKeys(i)
        labels(j) = oldLabels(i)
        if (hasWeights) weights(j) = oldWeights(i)
      }
      i += 1
    }
  }
}

private[jelmerk] object LabelStore {

  private val FormatVersion = 1

  private val LoadFactorNumerator   = 3
  private val LoadFactorDenominator = 4

  private val MinCapacity = 16

  def apply[TId: ClassTag: ObjectSerializer](expectedSize: Int = 0): LabelStore[TId] = {
    val capacity = capacityFor(expectedSize)
    new LabelStore[TId](
      new Array[TId](capacity),
      new Array[Boolean](capacity),
      new Array[Double](capacity),
      Array.emptyDoubleArray,
      0
    )
  }

  /** Loads a label store saved with [[LabelStore.save]], with room for `minCapacity` more items. */
  def load[TId: ClassTag](in: InputStream, minCapacity: Int = 0)(implicit
      idSerializer: ObjectSerializer[TId]
  ): LabelStore[TId] = {
    val objectIn = new ObjectInputStream(in)
    val version  = objectIn.readInt()
    if (version != FormatVersion) {
      throw new IOException(s"Cannot read labels saved in format version $version.")
    }
    val hasWeights = objectIn.readBoolean()
    val size       = objectIn.readInt()

    val store = LabelStore[TId](size + minCapacity)
    if (hasWeights) {
      store.weights = Array.fill(store.keys.length)(1.0)
    }
    var i = 0
    while (i < size) {
      val id     = idSerializer.read(objectIn)
      val label  = objectIn.readDouble()
      val weight = if (hasWeights) objectIn.readDouble() else 1.0
      store.put(id, label, weight)
      i += 1
    }
    store
  }

  private def capacityFor(expectedSize: Int): Int = {
    val needed = math.max(MinCapacity.toLong, expectedSize.toLong * LoadFactorDenominator / LoadFactorNumerator + 1)
    java.lang.Long.highestOneBit(needed - 1).toInt << 1
  }

  private def spread(hash: Int): Int = {
    val h = hash * 0x9e3779b9
    h ^ (h >>> 16)
  }
}
