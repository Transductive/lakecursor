/**
 * Spark driver listener for Hudi V2 streaming sources.
 * Register {@link io.transductive.lakewatch.LakewatchHudiSpark} before the query starts.
 * Spark and Hudi retain ownership of the streaming offset and checkpoint.
 */
package io.transductive.lakewatch;
