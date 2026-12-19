/**
 * Observe an incremental Apache Iceberg source in Flink 1.20.
 * Start with {@link io.transductive.lakewatch.LakewatchIceberg#wrap}.
 * The JobManager reports a single logical reader, including its split assignments.
 * For ordered streams with application-defined completion boundaries see
 * {@link io.transductive.lakewatch.LakewatchFlink}.
 */
package io.transductive.lakewatch;
