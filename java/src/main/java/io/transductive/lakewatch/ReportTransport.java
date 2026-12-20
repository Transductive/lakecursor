package io.transductive.lakewatch;

import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Message;
import io.grpc.HttpConnectProxiedSocketAddress;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.okhttp.OkHttpChannelBuilder;
import io.grpc.stub.MetadataUtils;
import lakewatch.v1.IngestionGrpc;
import lakewatch.v1.Lakewatch.Event;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/** One ordered sender per registration. Only the reporting thread opens connections. */
final class ReportTransport implements AutoCloseable {
    interface JsonEncoder { byte[] encode(Object value) throws IOException; }
    interface Splits { Map<String, Object> fields(boolean workers); }

    private final URI uri;
    private final JsonEncoder json;
    private ReportHttp http;
    private ManagedChannel channel;
    private IngestionGrpc.IngestionBlockingStub stub;
    private boolean closed;
    private long maxReportBytes;

    static URI endpoint(String address) {
        if (address.startsWith("http://") || address.startsWith("https://")) return ReportHttp.base(address);
        URI uri = URI.create(address.contains("://") ? address : "grpc://" + address);
        boolean tls = "grpcs".equals(uri.getScheme());
        if ((!tls && !"grpc".equals(uri.getScheme())) || uri.getHost() == null
                || uri.getRawUserInfo() != null || uri.getRawQuery() != null || uri.getRawFragment() != null
                || !uri.getRawPath().matches("/?") || uri.getPort() == 0 || uri.getPort() > 65535
                || uri.getRawAuthority().endsWith(":")) {
            throw new IllegalArgumentException("Expected a gRPC host without credentials or path, or an HTTP(S) URL");
        }
        if (uri.getPort() != -1) return uri;
        return URI.create(uri.getScheme() + "://" + uri.getHost() + (tls ? ":443" : ":50051"));
    }

    ReportTransport(String address, JsonEncoder json) {
        this.uri = endpoint(address);
        this.json = json;
    }

    private synchronized void open() throws IOException {
        if (closed) throw new IOException("Lakewatch sender closed");
        if (stub != null || http != null) return;
        var settings = ReportSettings.read(System.getenv());
        maxReportBytes = settings.maxReportBytes();
        if (uri.getScheme().startsWith("http")) {
            http = new ReportHttp(uri, settings);
            return;
        }
        var builder = OkHttpChannelBuilder.forAddress(uri.getHost(), uri.getPort()).disableRetry();
        if ("grpc".equals(uri.getScheme())) builder.usePlaintext();
        else builder.useTransportSecurity();
        if (settings.proxy() != null) {
            var proxy = new InetSocketAddress(settings.proxy().getHostString(), settings.proxy().getPort());
            if (proxy.isUnresolved()) throw new IOException("Cannot resolve Lakewatch proxy");
            builder.proxyDetector(target -> HttpConnectProxiedSocketAddress.newBuilder()
                    .setProxyAddress(proxy).setTargetAddress((InetSocketAddress) target).build());
        }
        if (settings.authorization() != null) {
            var headers = new Metadata();
            headers.put(Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER), settings.authorization());
            builder.intercept(MetadataUtils.newAttachHeadersInterceptor(headers));
        }
        channel = builder.build();
        stub = IngestionGrpc.newBlockingStub(channel);
    }

    void send(Map<String, Object> fields) throws IOException {
        open();
        if (fields.get("split_progress") instanceof Splits splits) {
            var report = new LinkedHashMap<>(fields);
            var full = splits.fields(true);
            report.put("split_progress", full);
            if (deliver(report)) return;
            // Only a size rejection permits a smaller report under the same event ID.
            if (!((List<?>) full.get("workers")).isEmpty()) {
                report.put("split_progress", splits.fields(false));
                if (deliver(report)) return;
            }
        } else if (deliver(fields)) return;
        throw new IOException("Lakewatch report exceeds server limit");
    }

    // Retry a transport failure once in order, retaining the exact message and event ID.
    private boolean deliver(Map<String, Object> fields) throws IOException {
        if (http != null) {
            byte[] body = json.encode(fields);
            if (body.length > maxReportBytes) return false;
            int status;
            try {
                status = http.post(body);
            } catch (IOException failure) {
                if (Thread.currentThread().isInterrupted()) throw failure;
                status = http.post(body);
            }
            if (status == 413) return false;
            if (status / 100 != 2) throw new IOException("Lakewatch HTTP " + status);
            return true;
        }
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
                // RESOURCE_EXHAUSTED is Lakewatch's storage budget, a separate error.
                if (code == Status.Code.OUT_OF_RANGE) return false;
                if (attempt == 0 && !Thread.currentThread().isInterrupted()
                        && (code == Status.Code.UNAVAILABLE || code == Status.Code.DEADLINE_EXCEEDED)) continue;
                throw new IOException("Lakewatch gRPC " + code, failure);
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
            if (field == null) throw new IllegalArgumentException("Unknown Lakewatch field " + key);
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

    @Override public synchronized void close() {
        closed = true;
        if (channel != null) channel.shutdownNow();
    }
}
