package io.transductive.lakecursor;

import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.HoodieTableVersion;
import org.apache.hudi.common.table.timeline.HoodieInstant;

import java.util.Collections;
import java.util.NavigableSet;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;

/** Completion-time boundaries shared by Hudi readers. Never infer a root from the active timeline. */
record HudiTimeline(NavigableSet<String> revisions, Set<String> completions) {
    static String dataset(HoodieTableMetaClient client) {
        var config = client.getTableConfig();
        String database = config.getDatabaseName();
        String table = config.getTableName();
        if (!ReaderNames.catalogName(table)) throw new IllegalArgumentException("Supply a Hudi dataset alias");
        String label = database == null || database.isBlank() ? table : database + "." + table;
        if (!ReaderNames.catalogName(label)) throw new IllegalArgumentException("Supply a Hudi dataset alias");
        return label;
    }

    static HudiTimeline read(HoodieTableMetaClient client) {
        if (client.getTableConfig().getTableVersion().lesserThan(HoodieTableVersion.EIGHT)) {
            throw new IllegalArgumentException("Completion-time offsets require Hudi table version 8 or newer");
        }
        var completed = client.reloadActiveTimeline().filterCompletedInstants();
        // Multiple writes can finish in one millisecond. They share a single reader boundary.
        var revisions = completed.getCommitsTimeline().getInstantsAsStream()
                .map(HoodieInstant::getCompletionTime).collect(Collectors.toCollection(TreeSet::new));
        var completions = completed.getInstantsAsStream()
                .map(HoodieInstant::getCompletionTime).collect(Collectors.toUnmodifiableSet());
        return new HudiTimeline(Collections.unmodifiableNavigableSet(revisions), completions);
    }

    String head() {
        return revisions.isEmpty() ? null : revisions.last();
    }

    // A cleaner or other service can move the source offset without adding a write.
    String through(String completionTime) {
        return completionTime == null || !completionTime.matches("[0-9]{17}")
                ? null : revisions.floor(completionTime);
    }
}
