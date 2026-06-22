package to.flip.udf;

import com.google.zetasketch.HyperLogLogPlusPlus;
import com.google.zetasketch.shaded.com.google.protobuf.ByteString;

import java.util.stream.Stream;

/**
 * UDTF: hllpp_init_bytes(value BINARY) -> TABLE(sketch BINARY)
 *
 * Equivalent to BigQuery HLL_COUNT.INIT(BYTES). Input bytes arrive as native
 * BINARY (Snowflake maps BINARY to Java byte[]), so no base64 decode is needed.
 *
 * Sketches built here are interchangeable with sketches built by BQ's BYTES
 * path, but NOT with STRING or INT64 sketches — merging across underlying types
 * throws.
 *
 * The ByteString import targets the shaded copy that zetasketch 0.1.0 ships
 * (its public surface uses the shaded type, not vanilla protobuf).
 *
 * See {@link HllppInitString} for the UDTF aggregation contract.
 */
public class HllppInitBytes {

    private static final int DEFAULT_NORMAL_PRECISION = 15;

    public static class OutputRow {
        public byte[] sketch;

        public OutputRow(byte[] sketch) {
            this.sketch = sketch;
        }
    }

    private final HyperLogLogPlusPlus<ByteString> sketch =
            new HyperLogLogPlusPlus.Builder()
                    .normalPrecision(DEFAULT_NORMAL_PRECISION)
                    .buildForBytes();

    public Stream<OutputRow> process(byte[] value) {
        if (value != null) sketch.add(ByteString.copyFrom(value));
        return Stream.empty();
    }

    public Stream<OutputRow> endPartition() {
        return Stream.of(new OutputRow(sketch.serializeToByteArray()));
    }
}
