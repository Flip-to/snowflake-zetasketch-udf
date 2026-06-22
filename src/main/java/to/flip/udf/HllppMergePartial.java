package to.flip.udf;

import com.google.zetasketch.HyperLogLogPlusPlus;

import java.util.stream.Stream;

/**
 * UDTF: hllpp_merge_partial(sketch BINARY) -> TABLE(sketch BINARY)
 *
 * Equivalent to BigQuery HLL_COUNT.MERGE_PARTIAL — merges serialized HLL++
 * sketches and emits a single combined sketch (still serialized bytes).
 *
 * Same raw-type handling as {@link HllppMerge}; only endPartition() differs —
 * it emits the combined sketch instead of the cardinality. An empty partition
 * emits a NULL sketch.
 */
public class HllppMergePartial {

    public static class OutputRow {
        public byte[] sketch;

        public OutputRow(byte[] sketch) {
            this.sketch = sketch;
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
        byte[] out = (sketch == null) ? null : sketch.serializeToByteArray();
        return Stream.of(new OutputRow(out));
    }
}
