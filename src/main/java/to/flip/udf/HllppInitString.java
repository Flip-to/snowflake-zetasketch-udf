package to.flip.udf;

import com.google.zetasketch.HyperLogLogPlusPlus;

import java.util.stream.Stream;

/**
 * UDTF: hllpp_init_string(value VARCHAR) -> TABLE(sketch BINARY)
 *
 * Equivalent to BigQuery HLL_COUNT.INIT(STRING) — builds a new HLL++ sketch
 * over STRING inputs and emits it as serialized bytes.
 *
 * Snowflake has no Java aggregate UDF, so aggregation is expressed as a UDTF:
 * the no-arg constructor runs once per partition, process() folds each row into
 * the sketch, and endPartition() emits the single combined sketch. Group with
 * {@code OVER (PARTITION BY ...)} in SQL (use {@code PARTITION BY 1} to build
 * one sketch over the whole input).
 *
 * Defaults to normal precision 15 (matches BigQuery default).
 *
 * STRING-typed only; INT64 / BYTES variants mirror this class with a different
 * HyperLogLogPlusPlus.Builder.buildFor{Longs,Bytes}() call.
 */
public class HllppInitString {

    private static final int DEFAULT_NORMAL_PRECISION = 15;

    public static class OutputRow {
        public byte[] sketch;

        public OutputRow(byte[] sketch) {
            this.sketch = sketch;
        }
    }

    private final HyperLogLogPlusPlus<String> sketch =
            new HyperLogLogPlusPlus.Builder()
                    .normalPrecision(DEFAULT_NORMAL_PRECISION)
                    .buildForStrings();

    public Stream<OutputRow> process(String value) {
        if (value != null) sketch.add(value);
        return Stream.empty();
    }

    public Stream<OutputRow> endPartition() {
        return Stream.of(new OutputRow(sketch.serializeToByteArray()));
    }
}
