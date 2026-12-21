package io.transductive.lakecursor;

import java.nio.charset.StandardCharsets;

/** Only derive public labels from recognizable identifiers, never storage locations. */
final class ReaderNames {
    private ReaderNames() {}

    static boolean catalogName(String name) {
        return name != null && name.length() <= 256 && name.getBytes(StandardCharsets.UTF_8).length <= 256
                && name.matches("[\\p{L}\\p{N}_$-]+(?:\\.[\\p{L}\\p{N}_$-]+)*");
    }
}
