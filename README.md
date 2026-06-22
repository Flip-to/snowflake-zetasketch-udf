# snowflake-zetasketch-udf

BigQuery-compatible HLL++ functions for **Snowflake**, implemented as Java
UDFs/UDTFs that wrap [google/zetasketch](https://github.com/google/zetasketch).
Lets Snowflake read and re-aggregate the same `HLL_COUNT.*` sketches that
BigQuery already produces — no recomputing distinct counts from raw events.

Sibling project of
[starrocks-zetasketch-udf](https://github.com/Flip-to/starrocks-zetasketch-udf);
same ZetaSketch core, re-shaped to Snowflake's UDF model.

## Why this differs from the StarRocks version

| | StarRocks | Snowflake |
|---|---|---|
| Aggregate functions | native Java **UDAF** | **no Java UDAF** — aggregation done via **UDTF** (`process` + `endPartition`) |
| Sketch wire format | base64 `STRING` (no `VARBINARY → byte[]`) | native **`BINARY`** ↔ `byte[]` (no base64) |
| Deploy | `CREATE FUNCTION ... file=<jar URL>` | `PUT` jar to a stage, `CREATE FUNCTION ... IMPORTS=(@stage/jar)` |

Snowflake's native UDAF support exists only in Python, but ZetaSketch is
Java-only (there is no BigQuery-compatible HLL++ in Python), so the aggregate
functions are expressed as Java **UDTFs** partitioned with `OVER (PARTITION BY
...)`.

## Functions

| UDF | Snowflake shape | BigQuery equivalent | Signature |
|---|---|---|---|
| `hllpp_init_string` | UDTF | `HLL_COUNT.INIT(STRING)` | `(VARCHAR) → TABLE(sketch BINARY)` |
| `hllpp_init_long` | UDTF | `HLL_COUNT.INIT(INT64)` | `(NUMBER) → TABLE(sketch BINARY)` |
| `hllpp_init_bytes` | UDTF | `HLL_COUNT.INIT(BYTES)` | `(BINARY) → TABLE(sketch BINARY)` |
| `hllpp_merge` | UDTF | `HLL_COUNT.MERGE` | `(BINARY) → TABLE(cardinality NUMBER)` |
| `hllpp_merge_partial` | UDTF | `HLL_COUNT.MERGE_PARTIAL` | `(BINARY) → TABLE(sketch BINARY)` |
| `hllpp_extract` | scalar | `HLL_COUNT.EXTRACT` | `(BINARY) → NUMBER` |

All sketches use normal precision **15** (BigQuery default). Sketches built by
`init_string` / `init_long` / `init_bytes` are **not** inter-mergeable — same
constraint as BigQuery; merging across underlying types throws inside
ZetaSketch.

## Build

```bash
./mvnw test                 # run unit tests
./mvnw package              # build shaded jar (also runs tests)
./mvnw package -DskipTests  # shaded jar without tests
```

Output: `target/snowflake-zetasketch-udf-X.Y.Z-jar-with-dependencies.jar`.

### Windows + corporate TLS

If `./mvnw` fails the handshake (`PKIX path building failed`) behind an MITM
proxy whose CA is not in JDK cacerts:

```powershell
$env:MAVEN_OPTS = "-Djavax.net.ssl.trustStoreType=WINDOWS-ROOT"
```

Or create local `.mvn/jvm.config` with that flag (`.gitignored`, so it won't
break Linux CI where `WINDOWS-ROOT` is not a valid truststore type).

## Deploy to Snowflake

Snowflake does not download jars from a URL — upload the shaded jar to a stage,
then register the functions. Run as a role with `CREATE FUNCTION` on the schema.

```sql
-- 1. stage to hold the jar
CREATE STAGE IF NOT EXISTS udf_stage;

-- 2. upload (snowsql / driver PUT; not runnable from the web UI)
PUT file://snowflake-zetasketch-udf-0.0.1-jar-with-dependencies.jar
    @udf_stage AUTO_COMPRESS=FALSE OVERWRITE=TRUE;

-- 3. scalar UDF (handler = Class.method)
CREATE OR REPLACE FUNCTION hllpp_extract(sketch BINARY)
RETURNS NUMBER
LANGUAGE JAVA
RUNTIME_VERSION = '17'
IMPORTS = ('@udf_stage/snowflake-zetasketch-udf-0.0.1-jar-with-dependencies.jar')
HANDLER = 'to.flip.udf.HllppExtract.evaluate';

-- 4. UDTFs (handler = Class name only, no .method)
CREATE OR REPLACE FUNCTION hllpp_init_string(value VARCHAR)
RETURNS TABLE(sketch BINARY)
LANGUAGE JAVA
RUNTIME_VERSION = '17'
IMPORTS = ('@udf_stage/snowflake-zetasketch-udf-0.0.1-jar-with-dependencies.jar')
HANDLER = 'to.flip.udf.HllppInitString';

CREATE OR REPLACE FUNCTION hllpp_init_long(value NUMBER)
RETURNS TABLE(sketch BINARY)
LANGUAGE JAVA
RUNTIME_VERSION = '17'
IMPORTS = ('@udf_stage/snowflake-zetasketch-udf-0.0.1-jar-with-dependencies.jar')
HANDLER = 'to.flip.udf.HllppInitLong';

CREATE OR REPLACE FUNCTION hllpp_init_bytes(value BINARY)
RETURNS TABLE(sketch BINARY)
LANGUAGE JAVA
RUNTIME_VERSION = '17'
IMPORTS = ('@udf_stage/snowflake-zetasketch-udf-0.0.1-jar-with-dependencies.jar')
HANDLER = 'to.flip.udf.HllppInitBytes';

CREATE OR REPLACE FUNCTION hllpp_merge(sketch BINARY)
RETURNS TABLE(cardinality NUMBER)
LANGUAGE JAVA
RUNTIME_VERSION = '17'
IMPORTS = ('@udf_stage/snowflake-zetasketch-udf-0.0.1-jar-with-dependencies.jar')
HANDLER = 'to.flip.udf.HllppMerge';

CREATE OR REPLACE FUNCTION hllpp_merge_partial(sketch BINARY)
RETURNS TABLE(sketch BINARY)
LANGUAGE JAVA
RUNTIME_VERSION = '17'
IMPORTS = ('@udf_stage/snowflake-zetasketch-udf-0.0.1-jar-with-dependencies.jar')
HANDLER = 'to.flip.udf.HllppMergePartial';
```

## Usage

UDTFs aggregate per partition. Use `OVER (PARTITION BY <key>)` for grouped
output, or `OVER (PARTITION BY 1)` to fold the entire input into one sketch.

```sql
-- build one sketch over a whole column
SELECT s.sketch
FROM events, TABLE(hllpp_init_string(user_id) OVER (PARTITION BY 1)) s;

-- per-group sketches
SELECT day, s.sketch
FROM events, TABLE(hllpp_init_string(user_id) OVER (PARTITION BY day)) s;

-- re-aggregate BigQuery sketches into a single distinct count
SELECT t.cardinality
FROM daily_sketches, TABLE(hllpp_merge(sketch) OVER (PARTITION BY 1)) t;

-- per-group re-aggregated count
SELECT campaign, t.cardinality
FROM daily_sketches, TABLE(hllpp_merge(sketch) OVER (PARTITION BY campaign)) t;

-- combine sketches into one rolled-up sketch (re-mergeable / re-extractable)
SELECT t.sketch
FROM daily_sketches, TABLE(hllpp_merge_partial(sketch) OVER (PARTITION BY 1)) t;

-- cardinality of a single stored sketch (scalar, no aggregation)
SELECT hllpp_extract(sketch) FROM rollup_sketches;
```

BigQuery exports HLL sketches as `BYTES`; load them into a Snowflake `BINARY`
column and feed them straight into `hllpp_merge` / `hllpp_extract`.

## Notes & gotchas

- **ZetaSketch 0.1.0** is the only version on Maven Central. Its protobuf is
  shaded to `com.google.zetasketch.shaded.com.google.protobuf` — `init_bytes`
  uses that shaded `ByteString`, not vanilla protobuf.
- The build relocates `com.google.protobuf` (and guava/errorprone/j2objc) under
  `to.flip.shaded.*` to avoid clashing with anything on Snowflake's UDF JVM
  classpath.
- `hllpp_merge` / `hllpp_merge_partial` hold a **raw** `HyperLogLogPlusPlus`
  because the underlying type isn't known until the first sketch arrives. The
  first row reifies it via `forProto(bytes)`; later rows use `merge(byte[])`.
- Java UDFs run inside Snowflake's sandboxed JVM and are slower than native
  functions — use these for cross-engine sketch reuse, not as a hot per-row
  path.
- Runtime: Snowflake supports Java 11 and 17; this targets **17**.
