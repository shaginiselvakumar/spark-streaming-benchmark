package bd31;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.nio.file.Paths;
import org.junit.jupiter.api.Test;

class TripTransformTest {
    @Test
    void outputEqualsSparkOutputForAllGoldenVectors() throws Exception {
        assertEquals(0, GoldenCheck.run(Paths.get("src/test/resources/transform_vectors.jsonl")));
    }
}
