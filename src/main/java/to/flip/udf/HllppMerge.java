package to.flip.udf;

import com.google.zetasketch.HyperLogLogPlusPlus;

import java.util.stream.Stream;

/**
 * UDTF: hllpp_merge(sketch BINARY) -> TABLE(cardinality NUMBER)
 *
 * Equivalent to BigQuery HLL_COUNT.MERGE — merges serialized HLL++ sketches
 * across rows and emits the final cardinality estimate for the partition.
 *
 * See {@link HllppInitString} for the UDTF aggregation contract. Group with
 * {@code OVER (PARTITION BY ...)} (use {@code PARTITION BY 1} to fold all
 * sketches into one count).
 *
 * The sketch is held as a raw type because the underlying type (String / Long /
 * ByteString) is not known until the first input sketch arrives. ZetaSketch's
 * HyperLogLogPlusPlus.forProto(bytes) reconstructs the properly-typed sketch at
 * runtime; subsequent merges use the byte[] overload of merge(), which
 * round-trips through the proto wire format. Mixing underlying types throws
 * inside ZetaSketch.
 */
public class HllppMerge {

    public static class OutputRow {
        public Long cardinality;

        public OutputRow(Long cardinality) {
            this.cardinality = cardinality;
        }
    }

    @SuppressWarnings("rawtypes")
    private HyperLogLogPlusPlus sketch;

    @SuppressWarnings("unchecked")
    public Stream<OutputRow> process(byte[] bytes) {
        if (bytes == null) return Stream.empty();
        if (sketch == null) {
            sketch = HyperLogLogPlusPlus.forProto(bytes);
        } else {
            sketch.merge(bytes);
        }
        return Stream.empty();
    }

    public Stream<OutputRow> endPartition() {
        long result = (sketch == null) ? 0L : sketch.result();
        return Stream.of(new OutputRow(result));
    }
}
