package io.transductive.lakecursor;

import org.apache.iceberg.flink.source.split.IcebergSourceSplit;

import java.util.StringJoiner;

/** Iceberg deserializes whole-file BaseFileScanTasks as SplitScanTasks.
 * The task class is part of splitId(). Rebuild the worker's key from the ordered
 * ranges without rewriting paths, serializing twice or changing native state.
 */
final class IcebergSplitIds {
    private IcebergSplitIds() {}

    static String workerId(IcebergSourceSplit split) {
        var files = new StringJoiner(", ", "IcebergSourceSplit{files=[", "]}");
        for (var task : split.task().files()) {
            files.add("SplitScanTask{file=" + task.file().location()
                    + ", start=" + task.start() + ", length=" + task.length() + "}");
        }
        return files.toString();
    }
}
