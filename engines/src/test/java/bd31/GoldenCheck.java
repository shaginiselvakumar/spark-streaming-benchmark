package bd31;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.List;

/** Compares TripTransform with the vectors produced by the Spark query. No test framework needed. */
public final class GoldenCheck {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    /** Returns the number of vectors that do not match (0 = all equal). */
    public static int run(Path file) throws Exception {
        List<String> lines = Files.readAllLines(file);
        int bad = 0;
        int total = 0;
        for (String line : lines) {
            if (line.trim().isEmpty()) continue;
            total++;
            JsonNode v = MAPPER.readTree(line);
            String actual = TripTransform.transform(v.get("input").asText());
            JsonNode expected = MAPPER.readTree(v.get("expected").asText());
            if (!expected.equals(MAPPER.readTree(actual))) {
                bad++;
                System.out.println("MISMATCH\n  input   : " + v.get("input").asText()
                        + "\n  expected: " + v.get("expected").asText() + "\n  actual  : " + actual);
            }
        }
        System.out.println("golden vectors: " + total + " checked, " + bad + " mismatched");
        return bad;
    }

    public static void main(String[] args) throws Exception {
        Path p = Paths.get(args.length > 0 ? args[0] : "src/test/resources/transform_vectors.jsonl");
        System.exit(run(p) == 0 ? 0 : 1);
    }
}
