package bd31;

import java.util.HashMap;
import java.util.Map;

/** Minimal "--key value" argument parser shared by the engine jobs. */
final class Args {
    private final Map<String, String> values = new HashMap<>();

    static Args parse(String[] argv) {
        Args a = new Args();
        for (int i = 0; i < argv.length; i++) {
            if (argv[i].startsWith("--")) {
                String key = argv[i].substring(2);
                String value = (i + 1 < argv.length && !argv[i + 1].startsWith("--")) ? argv[++i] : "true";
                a.values.put(key, value);
            }
        }
        return a;
    }

    String get(String key, String dflt) { return values.getOrDefault(key, dflt); }
    int getInt(String key, int dflt) { return Integer.parseInt(get(key, String.valueOf(dflt))); }
    long getLong(String key, long dflt) { return Long.parseLong(get(key, String.valueOf(dflt))); }
}
