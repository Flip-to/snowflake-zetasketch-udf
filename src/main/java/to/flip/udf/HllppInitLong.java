package to.flip.udf;

import com.google.zetasketch.HyperLogLogPlusPlus;

import java.util.stream.Stream;

/**
 * UDTF: hllpp_init_long(value NUMBER) -> TABLE(sketch BINARY)
 *
 * Equivalent to BigQuery HLL_COUNT.INIT(INT64). Sketches built by this UDTF are
 * interchangeable with sketches built by BQ's INT64 path, but NOT with STRING
 * or BYTES sketches — merging across underlying types throws.
 *
 * See {@link HllppInitString} for the UDTF aggregation contract. Defaults to
 * normal precision 15 to match BigQuery.
 */
public class HllppInitLong {

    private static final int DEFAULT_NORMAL_PRECISION = 15;

    public static class OutputRow {
        public byte[] sketch;

        public OutputRow(byte[] sketch) {
            this.sketch = sketch;
        }
    }

    private final HyperLogLogPlusPlus<Long> sketch =
            new HyperLogLogPlusPlus.Builder()
                    .normalPrecision(DEFAULT_NORMAL_PRECISION)
                    .buildForLongs();

    public Stream<OutputRow> process(Long value) {
        if (value != null) sketch.add(value.longValue());
        return Stream.empty();
    }

    public Stream<OutputRow> endPartition() {
        return Stream.of(new OutputRow(sketch.serializeToByteArray()));
    }
}
