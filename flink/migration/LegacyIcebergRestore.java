package io.transductive.migration;

import org.apache.flink.api.connector.source.*;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.iceberg.flink.source.IcebergSource;
import org.apache.iceberg.flink.source.enumerator.IcebergEnumeratorState;
import org.apache.iceberg.flink.source.split.IcebergSourceSplit;

import java.io.IOException;
import java.nio.ByteBuffer;

/**
 * One-time recovery for savepoints from 4475382. No Lakewatch dependency, state, or reporting.
 * After restoring, take a new native savepoint and remove this adapter.
 */
public final class LegacyIcebergRestore<T> implements Source<T, IcebergSourceSplit, IcebergEnumeratorState> {
    private final IcebergSource<T> source;

    public LegacyIcebergRestore(IcebergSource<T> source) {
        this.source = source;
    }

    @Override public Boundedness getBoundedness() { return source.getBoundedness(); }
    @Override public SourceReader<T, IcebergSourceSplit> createReader(SourceReaderContext context) {
        return source.createReader(context);
    }
    @Override public SimpleVersionedSerializer<IcebergSourceSplit> getSplitSerializer() {
        return source.getSplitSerializer();
    }
    @Override public SplitEnumerator<IcebergSourceSplit, IcebergEnumeratorState> createEnumerator(
            SplitEnumeratorContext<IcebergSourceSplit> context) {
        return source.createEnumerator(context);
    }
    @Override public SplitEnumerator<IcebergSourceSplit, IcebergEnumeratorState> restoreEnumerator(
            SplitEnumeratorContext<IcebergSourceSplit> context, IcebergEnumeratorState state) {
        return source.restoreEnumerator(context, state);
    }

    @Override public SimpleVersionedSerializer<IcebergEnumeratorState> getEnumeratorCheckpointSerializer() {
        var nativeSerializer = source.getEnumeratorCheckpointSerializer();
        return new SimpleVersionedSerializer<>() {
            @Override public int getVersion() { return nativeSerializer.getVersion(); }
            @Override public byte[] serialize(IcebergEnumeratorState state) throws IOException {
                return nativeSerializer.serialize(state);
            }
            @Override public IcebergEnumeratorState deserialize(int version, byte[] data) throws IOException {
                if (version != 1001) return nativeSerializer.deserialize(version, data);
                // The old envelope stored the native version and length before Iceberg's bytes.
                var buffer = ByteBuffer.wrap(data);
                if (buffer.remaining() < 8) throw new IOException("Incomplete legacy checkpoint");
                int nativeVersion = buffer.getInt();
                int length = buffer.getInt();
                if (length < 0 || length > buffer.remaining()) throw new IOException("Invalid Iceberg state length");
                byte[] iceberg = new byte[length];
                buffer.get(iceberg);
                return nativeSerializer.deserialize(nativeVersion, iceberg);
            }
        };
    }
}
