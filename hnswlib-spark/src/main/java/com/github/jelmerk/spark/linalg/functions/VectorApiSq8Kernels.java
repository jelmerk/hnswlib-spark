package com.github.jelmerk.spark.linalg.functions;

import java.nio.ByteOrder;

import jdk.incubator.vector.IntVector;
import jdk.incubator.vector.VectorOperators;
import jdk.incubator.vector.VectorSpecies;

/**
 * Kernels for codes of unsigned bytes that use the JDK 17 vector API. Each step loads the bytes as an int vector of
 * the preferred size and takes the four bytes of every lane apart with shifts and masks.
 */
public final class VectorApiSq8Kernels {

    private static final VectorSpecies<Integer> INTS = IntVector.SPECIES_PREFERRED;

    private static final int STEP = INTS.vectorByteSize();

    private VectorApiSq8Kernels() {
    }

    /**
     * Returns the sum of the squared differences between the unsigned bytes of {@code a} and {@code b}.
     */
    public static int squaredDifference(byte[] a, byte[] b) {
        IntVector sum0 = IntVector.zero(INTS);
        IntVector sum1 = IntVector.zero(INTS);
        IntVector sum2 = IntVector.zero(INTS);
        IntVector sum3 = IntVector.zero(INTS);
        int bound = a.length - a.length % STEP;
        int i = 0;
        for (; i < bound; i += STEP) {
            IntVector va = IntVector.fromByteArray(INTS, a, i, ByteOrder.LITTLE_ENDIAN);
            IntVector vb = IntVector.fromByteArray(INTS, b, i, ByteOrder.LITTLE_ENDIAN);
            IntVector diff0 = unsignedByte(va, 0).sub(unsignedByte(vb, 0));
            IntVector diff1 = unsignedByte(va, 8).sub(unsignedByte(vb, 8));
            IntVector diff2 = unsignedByte(va, 16).sub(unsignedByte(vb, 16));
            IntVector diff3 = va.lanewise(VectorOperators.LSHR, 24).sub(vb.lanewise(VectorOperators.LSHR, 24));
            sum0 = sum0.add(diff0.mul(diff0));
            sum1 = sum1.add(diff1.mul(diff1));
            sum2 = sum2.add(diff2.mul(diff2));
            sum3 = sum3.add(diff3.mul(diff3));
        }
        int result = sum0.add(sum1).add(sum2.add(sum3)).reduceLanes(VectorOperators.ADD);
        for (; i < a.length; i++) {
            int diff = (a[i] & 0xff) - (b[i] & 0xff);
            result += diff * diff;
        }
        return result;
    }

    /**
     * Returns the dot product of the unsigned bytes of {@code a} and {@code b}.
     */
    public static int dotProduct(byte[] a, byte[] b) {
        IntVector sum0 = IntVector.zero(INTS);
        IntVector sum1 = IntVector.zero(INTS);
        IntVector sum2 = IntVector.zero(INTS);
        IntVector sum3 = IntVector.zero(INTS);
        int bound = a.length - a.length % STEP;
        int i = 0;
        for (; i < bound; i += STEP) {
            IntVector va = IntVector.fromByteArray(INTS, a, i, ByteOrder.LITTLE_ENDIAN);
            IntVector vb = IntVector.fromByteArray(INTS, b, i, ByteOrder.LITTLE_ENDIAN);
            sum0 = sum0.add(unsignedByte(va, 0).mul(unsignedByte(vb, 0)));
            sum1 = sum1.add(unsignedByte(va, 8).mul(unsignedByte(vb, 8)));
            sum2 = sum2.add(unsignedByte(va, 16).mul(unsignedByte(vb, 16)));
            sum3 = sum3.add(va.lanewise(VectorOperators.LSHR, 24).mul(vb.lanewise(VectorOperators.LSHR, 24)));
        }
        int result = sum0.add(sum1).add(sum2.add(sum3)).reduceLanes(VectorOperators.ADD);
        for (; i < a.length; i++) {
            result += (a[i] & 0xff) * (b[i] & 0xff);
        }
        return result;
    }

    private static IntVector unsignedByte(IntVector lanes, int shift) {
        return lanes.lanewise(VectorOperators.LSHR, shift).and(0xff);
    }
}
