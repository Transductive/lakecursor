package io.transductive.lakecursor;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.hudi.common.table.HoodieTableMetaClient;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.LinkedHashSet;

/** One ordered queue per coordinator. No table reads or network calls on the Flink coordinator thread. */
final class HudiFlinkReporter implements AutoCloseable {
    private static final ObjectMapper JSON = new ObjectMapper();
    private final HoodieTableMetaClient table;
    private final ReaderReport.Identity identity;
    private final OrderedReporter sender;
    private HoodieTableMetaClient reader;
    private final ReportTransport transport;
    private String previousHead;
    private final LinkedHashSet<String> confirmed = new LinkedHashSet<>();

    HudiFlinkReporter(LakecursorHudiFlink.Config config, HoodieTableMetaClient table) {
        this.transport = new ReportTransport(config.endpoint(), JSON::writeValueAsBytes);
        this.identity = new ReaderReport.Identity(config.dataset(), config.consumer(), "main", null, "Flink", "Hudi", System.currentTimeMillis());
        this.sender = new OrderedReporter("lakecursor-hudi-flink", transport);
        this.table = table;
    }

    void discovered(String requested, String offset) {
        sender.submit(() -> {
            if (reader == null) reader = HoodieTableMetaClient.reload(table);
            var timeline = HudiTimeline.read(reader);
            // For all-archived ranges Hudi can substitute an active file-slice
            // threshold for the actual offset. Require evidence for both instants.
            if (timeline.revisions().contains(offset) && reader.getActiveTimeline().getCommitsTimeline()
                    .filterCompletedInstants().getInstantsAsStream()
                    .anyMatch(i -> requested.equals(i.requestedTime()) && i.getCompletionTime().compareTo(offset) <= 0)) {
                confirmed.add(offset);
                if (confirmed.size() > 1024) confirmed.remove(confirmed.iterator().next());
            }
            String head = timeline.head();
            if (head == null || head.equals(previousHead)) return;
            // Limit history and link each write only to an actual preceding write.
            var nodes = new ArrayDeque<String>();
            for (String id : timeline.revisions().descendingSet()) {
                if (nodes.size() == 100 || id.equals(previousHead)) break;
                nodes.addFirst(id);
            }
            long observedAt = System.currentTimeMillis();
            for (String id : nodes) {
                var node = identity.event(ReaderReport.Kind.OBSERVED, observedAt);
                node.put("revision", id);
                node.put("revision_type", "instant");
                node.put("observed_head", id.equals(head));
                String parent = timeline.revisions().lower(id);
                if (parent != null) node.put("parent", parent);
                transport.send(node.build());
            }
            previousHead = head;
        });
    }

    void progress(SplitTracker.Progress splits) {
        var report = identity.event(ReaderReport.Kind.PROGRESS);
        report.put("current", splits.revision());
        report.put("split_progress", splits);
        var event = report.build();
        sender.submit(() -> sendConfirmed(event, splits));
    }

    void processed(SplitTracker.Progress splits) {
        var report = identity.event(ReaderReport.Kind.PROCESSED);
        report.put("revision", splits.revision());
        report.put("split_progress", splits);
        var event = report.build();
        sender.submit(() -> sendConfirmed(event, splits));
    }

    void checkpoint(String offset) {
        var report = identity.event(ReaderReport.Kind.CHECKPOINT);
        report.put("revision", offset);
        var event = report.build();
        sender.submit(() -> {
            if (confirmed.contains(offset)) transport.send(event);
        });
    }

    private void sendConfirmed(ReaderReport report, SplitTracker.Progress splits) throws IOException {
        if (!confirmed.contains(splits.revision())) return;
        if (splits.workers().stream().anyMatch(worker ->
                (!worker.current().isEmpty() && !confirmed.contains(worker.current())) ||
                (!worker.last_finished().isEmpty() && !confirmed.contains(worker.last_finished())))) {
            report = report.without("split_progress");
        }
        transport.send(report);
    }

    @Override public void close() { sender.close(); }
}
