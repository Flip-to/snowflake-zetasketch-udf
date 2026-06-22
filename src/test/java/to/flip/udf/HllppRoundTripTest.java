package to.flip.udf;

import com.google.zetasketch.HyperLogLogPlusPlus;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Unit tests for the Snowflake handlers. UDTFs are driven directly: construct
 * the handler (one instance == one partition), feed rows through process(),
 * then read the single row emitted by endPartition().
 */
class HllppRoundTripTest {

    @Test
    void initEmits_extract_matchesCardinality() {
        HllppInitString init = new HllppInitString();
        for (int i = 0; i < 10_000; i++) init.process("u-" + i);
        byte[] sketch = endInit(init);
        assertNotNull(sketch);

        long est = new HllppExtract().evaluate(sketch);
        assertWithinRelativeError(10_000L, est, 0.02);
    }

    @Test
    void merge_acrossPartitions_matchesUnion() {
        HllppInitString a = new HllppInitString();
        for (int i = 0; i < 5_000; i++) a.process("u-" + i);
        byte[] sketchA = endInit(a);

        HllppInitString b = new HllppInitString();
        for (int i = 2_500; i < 7_500; i++) b.process("u-" + i);
        byte[] sketchB = endInit(b);

        HllppMerge merge = new HllppMerge();
        merge.process(sketchA);
        merge.process(sketchB);
        long est = merge.endPartition().findFirst().orElseThrow().cardinality;

        assertWithinRelativeError(7_500L, est, 0.02);
    }

    @Test
    void mergePartial_outputs_extractableSketch() {
        HllppInitString a = new HllppInitString();
        for (int i = 0; i < 3_000; i++) a.process(UUID.randomUUID().toString());
        byte[] sketchA = endInit(a);

        HllppMergePartial mp = new HllppMergePartial();
        mp.process(sketchA);
        byte[] combined = mp.endPartition().findFirst().orElseThrow().sketch;
        assertNotNull(combined);

        long est = new HllppExtract().evaluate(combined);
        assertWithinRelativeError(3_000L, est, 0.02);
    }

    @Test
    void initLong_extract_matchesCardinality() {
        HllppInitLong init = new HllppInitLong();
        for (long i = 0; i < 10_000; i++) init.process(i);
        byte[] sketch = init.endPartition().findFirst().orElseThrow().sketch;
        long est = new HllppExtract().evaluate(sketch);
        assertWithinRelativeError(10_000L, est, 0.02);
    }

    @Test
    void initBytes_extract_matchesCardinality() {
        HllppInitBytes init = new HllppInitBytes();
        for (int i = 0; i < 10_000; i++) {
            init.process(ByteBuffer.allocate(4).putInt(i).array());
        }
        byte[] sketch = init.endPartition().findFirst().orElseThrow().sketch;
        long est = new HllppExtract().evaluate(sketch);
        assertWithinRelativeError(10_000L, est, 0.02);
    }

    @Test
    void crossTypeMerge_throws() {
        HllppInitString stringInit = new HllppInitString();
        stringInit.process("u-1");
        byte[] stringSketch = endInit(stringInit);

        HllppInitLong longInit = new HllppInitLong();
        longInit.process(1L);
        byte[] longSketch = longInit.endPartition().findFirst().orElseThrow().sketch;

        HllppMerge merge = new HllppMerge();
        merge.process(stringSketch);
        assertThrows(Exception.class,
                () -> merge.process(longSketch),
                "merging across underlying types must throw");
    }

    @Test
    void nullInputs_areNoOps() {
        HllppInitString init = new HllppInitString();
        init.process(null);
        byte[] sketch = endInit(init);
        long est = new HllppExtract().evaluate(sketch);
        assertEquals(0L, est);
    }

    @Test
    void emptyMergePartition_returnsZero() {
        HllppMerge merge = new HllppMerge();
        long est = merge.endPartition().findFirst().orElseThrow().cardinality;
        assertEquals(0L, est);
    }

    private static byte[] endInit(HllppInitString init) {
        return init.endPartition().findFirst().orElseThrow().sketch;
    }

    private static void assertWithinRelativeError(long expected, long actual, double tolerance) {
        double err = Math.abs(actual - expected) / (double) expected;
        assertTrue(err <= tolerance,
                "expected ~" + expected + " ± " + (tolerance * 100) + "%, got " + actual);
    }
}
