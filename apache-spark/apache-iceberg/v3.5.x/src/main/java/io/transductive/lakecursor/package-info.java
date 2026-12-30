/**
 * Driver-side observation for a named Spark 3.5 Structured Streaming micro-batch query.
 * Register {@link io.transductive.lakecursor.LakecursorSpark} before starting the stream.
 * Keep the listener open until the last batch you want to observe.
 */
package io.transductive.lakecursor;
