package bd31;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Duration;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;

/**
 * The same query as src/bd31/transform.py, written for the JVM engines (Flink, Kafka Streams).
 * Output must equal Spark's output for every vector in transform_vectors.jsonl (see GoldenCheck).
 * Rules copied from the Spark query: a field that is missing or cannot be computed is left out of
 * the output; input that is not a JSON object gives "{}".
 */
public final class TripTransform {
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final DateTimeFormatter TS = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

    private TripTransform() { }

    public static String transform(String json) {
        JsonNode n = null;
        if (json != null && !json.isEmpty()) {
            try {
                n = MAPPER.readTree(json);
            } catch (Exception e) {
                n = null;
            }
        }
        if (n == null || !n.isObject()) {
            return "{}";
        }

        Long eventTs = longOf(n, "event_ts_ms");
        Long seq = longOf(n, "seq");
        Integer pu = intOf(n, "pu_location_id");
        Integer dof = intOf(n, "do_location_id");
        Double dist = doubleOf(n, "trip_distance");
        Double fare = doubleOf(n, "fare_amount");
        Double tip = doubleOf(n, "tip_amount");
        Double total = doubleOf(n, "total_amount");

        Long duration = null;
        String pick = textOf(n, "pickup_ts");
        String drop = textOf(n, "dropoff_ts");
        if (pick != null && drop != null) {
            try {
                duration = Duration.between(LocalDateTime.parse(pick, TS), LocalDateTime.parse(drop, TS)).getSeconds();
            } catch (DateTimeParseException e) {
                duration = null;
            }
        }

        ObjectNode out = MAPPER.createObjectNode();      // keeps insertion order = OUTPUT_FIELDS
        if (eventTs != null) out.put("event_ts_ms", eventTs);
        if (seq != null) out.put("seq", seq);
        if (pu != null) out.put("pu_location_id", pu);
        if (dof != null) out.put("do_location_id", dof);
        if (dist != null) out.put("trip_distance", dist);
        if (fare != null) out.put("fare_amount", fare);
        if (tip != null) out.put("tip_amount", tip);
        if (total != null) out.put("total_amount", total);
        if (duration != null) out.put("duration_s", duration);
        if (fare != null && dist != null && dist > 0) out.put("fare_per_mile", round(fare / dist, 2));
        if (tip != null && fare != null && fare > 0) out.put("tip_pct", round(tip / fare * 100, 1));
        if (dist != null && duration != null && duration > 0) out.put("speed_mph", round(dist / (duration / 3600.0), 1));
        return out.toString();
    }

    /** Spark's round(): the shortest decimal form of the double, rounded half up. */
    static double round(double v, int scale) {
        return new BigDecimal(Double.toString(v)).setScale(scale, RoundingMode.HALF_UP).doubleValue();
    }

    private static Long longOf(JsonNode n, String f) { JsonNode v = n.get(f); return (v != null && v.isNumber()) ? v.asLong() : null; }
    private static Integer intOf(JsonNode n, String f) { JsonNode v = n.get(f); return (v != null && v.isNumber()) ? v.asInt() : null; }
    private static Double doubleOf(JsonNode n, String f) { JsonNode v = n.get(f); return (v != null && v.isNumber()) ? v.asDouble() : null; }
    private static String textOf(JsonNode n, String f) { JsonNode v = n.get(f); return (v != null && v.isTextual()) ? v.asText() : null; }
}
