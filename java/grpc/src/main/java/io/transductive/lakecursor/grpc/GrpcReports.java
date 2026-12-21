package io.transductive.lakecursor.grpc;

import io.transductive.lakecursor.spi.ReportPlugin;

import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Message;
import io.grpc.HttpConnectProxiedSocketAddress;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.okhttp.OkHttpChannelBuilder;
import io.grpc.stub.MetadataUtils;
import lakecursor.v1.IngestionGrpc;
import lakecursor.v1.Lakecursor.Event;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/** A single provider supplies the HTTP codec and the optional gRPC channel. */
public final class GrpcReports implements ReportPlugin {
    private ManagedChannel channel;
    private IngestionGrpc.IngestionBlockingStub stub;

    @Override public byte[] encode(Map<String, Object> fields) {
        return protobuf(fields).toByteArray();
    }

    @Override public void connect(URI uri, String authorization, InetSocketAddress address) throws IOException {
        var builder = OkHttpChannelBuilder.forAddress(uri.getHost(), uri.getPort()).disableRetry();
        if ("grpc".equals(uri.getScheme())) builder.usePlaintext();
        else builder.useTransportSecurity();
        if (address != null) {
            var proxy = new InetSocketAddress(address.getHostString(), address.getPort());
            if (proxy.isUnresolved()) throw new IOException("Cannot resolve Lakecursor proxy");
            builder.proxyDetector(target -> HttpConnectProxiedSocketAddress.newBuilder()
                    .setProxyAddress(proxy).setTargetAddress((InetSocketAddress) target).build());
        }
        if (authorization != null) {
            var headers = new Metadata();
            headers.put(Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER), authorization);
            builder.intercept(MetadataUtils.newAttachHeadersInterceptor(headers));
        }
        channel = builder.build();
        stub = IngestionGrpc.newBlockingStub(channel);
    }

    @Override public boolean send(Map<String, Object> fields, long maxReportBytes) throws IOException {
        Event event = protobuf(fields);
        if (event.getSerializedSize() > maxReportBytes) return false;
        for (int attempt = 0; ; attempt++) {
            try {
                var receipt = stub.withDeadlineAfter(2500, TimeUnit.MILLISECONDS).report(event);
                if (!event.getEventId().equals(receipt.getEventId())) throw new IOException("Unexpected receipt");
                return true;
            } catch (StatusRuntimeException failure) {
                var code = failure.getStatus().getCode();
                // Tonic uses OUT_OF_RANGE for a message over its decoding limit.
                // RESOURCE_EXHAUSTED is Lakecursor's storage budget, a separate error.
                if (code == Status.Code.OUT_OF_RANGE) return false;
                if (attempt == 0 && !Thread.currentThread().isInterrupted()
                        && (code == Status.Code.UNAVAILABLE || code == Status.Code.DEADLINE_EXCEEDED)) continue;
                throw new IOException("Lakecursor gRPC " + code, failure);
            }
        }
    }

    // Use the generated schema directly. No Jackson round trip, and optional zero stays present.
    static Event protobuf(Map<String, Object> fields) {
        var builder = Event.newBuilder();
        populate(builder, fields);
        return builder.build();
    }

    private static void populate(Message.Builder builder, Map<?, ?> fields) {
        for (var entry : fields.entrySet()) {
            var value = entry.getValue();
            if (value == null) continue;
            var key = (String) entry.getKey();
            var field = builder.getDescriptorForType().findFieldByName(key.equals("type") ? "kind" : key);
            if (field == null) throw new IllegalArgumentException("Unknown Lakecursor field " + key);
            if (field.isRepeated()) {
                for (var item : (List<?>) value) builder.addRepeatedField(field, nested(builder, field, item));
            } else if (field.getJavaType() == FieldDescriptor.JavaType.MESSAGE) {
                builder.setField(field, nested(builder, field, value));
            } else {
                builder.setField(field, value);
            }
        }
    }

    private static Message nested(Message.Builder parent, FieldDescriptor field, Object value) {
        var builder = parent.newBuilderForField(field);
        populate(builder, (Map<?, ?>) value);
        return builder.build();
    }

    @Override public void close() {
        if (channel != null) channel.shutdownNow();
    }
}
