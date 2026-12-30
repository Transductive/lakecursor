/**
 * Observe an incremental Apache Iceberg source in Flink 1.20.
 * Start with {@link io.transductive.lakecursor.LakecursorIceberg#wrap}.
 * The JobManager reports a single logical reader, including its split assignments.
 * For ordered streams with application-defined completion boundaries see
 * {@link io.transductive.lakecursor.LakecursorFlink}.
 */
package io.transductive.lakecursor;
