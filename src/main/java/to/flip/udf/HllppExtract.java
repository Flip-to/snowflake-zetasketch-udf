package to.flip.udf;

import com.google.zetasketch.HyperLogLogPlusPlus;

/**
 * Scalar UDF: hllpp_extract(sketch BINARY) -> NUMBER
 *
 * Equivalent to BigQuery HLL_COUNT.EXTRACT — returns the cardinality estimate
 * of a single serialized HLL++ sketch.
 *
 * Snowflake maps SQL BINARY to Java byte[] directly, so the sketch bytes are
 * consumed as-is (no base64). A NULL input returns NULL.
 */
public class HllppExtract {

    public Long evaluate(byte[] sketch) {
        if (sketch == null) return null;
        HyperLogLogPlusPlus<?> hll = HyperLogLogPlusPlus.forProto(sketch);
        return hll.result();
    }
}
