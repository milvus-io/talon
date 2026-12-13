package io.milvus.talon;

import java.io.IOException;
import java.io.DataInputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Validates this client's codec against the conformance vectors.
 *
 * <p>This is the test that makes a pure-JVM implementation defensible. The wire
 * protocol is implemented twice — here and in Rust — and the failure mode of
 * drift is subtle: a client that occasionally reads a stale version rather than
 * one that crashes. The vectors are generated from the Rust implementation, so
 * asserting against them turns "these agree today" into "a Rust change that
 * alters the wire fails a test".
 *
 * <p>Deliberately dependency-free: a hand-rolled JSON reader and assertions
 * rather than JUnit and Jackson, so the client jar has no test-only transitive
 * dependencies and the suite runs with nothing but a JDK.
 */
public final class ConformanceTest {

    private static int passed = 0;
    private static final List<String> failures = new ArrayList<>();

    public static void main(String[] args) throws Exception {
        Path vectors = locateVectors(args);
        Map<String, byte[]> byName = parseVectors(Files.readString(vectors));
        System.out.println("loaded " + byName.size() + " vectors from " + vectors);

        check("OSS and COS object IDs use the Rust backend tags", () -> {
            ObjectId ali = ObjectId.parse("ali://bucket/object");
            assertEquals("ali://bucket/object", ali.toString(), "OSS URI");
            assertEquals(3, Messages.backendTag(ali.backend()), "OSS tag");
            assertEquals(ali.backend(), Messages.backendFrom(3), "decoded OSS backend");

            ObjectId tc = ObjectId.parse("tc://bucket/object");
            assertEquals("tc://bucket/object", tc.toString(), "COS URI");
            assertEquals(4, Messages.backendTag(tc.backend()), "COS tag");
            assertEquals(tc.backend(), Messages.backendFrom(4), "decoded COS backend");
        });

        check("persistent discovery matches Rust", () -> {
            Messages.Discovery view = Messages.readDiscovery(body(byName.get("control.membership_instances")));
            assertEquals(7L, view.topology(), "topology");
            assertTrue(view.zoneAffinity(), "zone affinity enabled");
            assertEquals("z", view.clientZone(), "client zone");
            assertEquals(2, view.workers().size(), "logical members");
            assertEquals(0, view.workers().get(0).state(), "offline logical owner");
            assertEquals("process-2", view.workers().get(1).instance(), "incarnation");
            Messages.Discovery legacy = Messages.readDiscovery(body(byName.get("control.membership_instances_v6")));
            assertEquals(new Messages.Discovery(view.topology(), view.state(), view.validForMs(),
                    false, null, view.workers()), legacy, "schema 6 membership without hints");
            Messages.Response failure = body(byName.get("control.unavailable"));
            assertEquals(Messages.TAG_CONTROL_FAILURE, failure.tag, "control failure tag");
            TalonException error = TalonException.decode(failure.body);
            assertEquals(TalonException.Code.UNAVAILABLE, error.code(), "availability code");
            assertTrue(error.fallbackEligible(), "advisory fallback");
            assertTrue(!new TalonException(TalonException.Code.VERSION_MISMATCH, "unavailable").fallbackEligible(), "no string classification");
        });
        check("v2 carrier envelope matches Rust", () -> {
            TraceContext parent = TraceContext.fromW3c("00-11111111111111111111111111111111-2222222222222222-01", "vendor=value");
            assertBytes(byName.get("v2.range.context"), Frame.envelope(byName.get("data.range_request"), parent, null));
            assertBytes(byName.get("v2.response.raw"), Frame.decode(byName.get("v2.response.raw")).encode());
            assertTrue(TraceContext.fromW3c("invalid", null) == null, "invalid parent");
        });
        check("context override, nesting and capability policy", () -> {
            TraceContext a = TraceContext.fromW3c("00-11111111111111111111111111111111-1111111111111111-00", null);
            TraceContext b = TraceContext.fromW3c("00-22222222222222222222222222222222-2222222222222222-00", null);
            byte[] frame = byName.get("data.range_request");
            Telemetry.configure(java.util.Set.of("worker"), () -> a);
            Telemetry.call(RequestOptions.INHERIT, () -> {
                assertBytes(Frame.envelope(frame, a, null), Frame.envelope(frame, "worker"));
                Telemetry.call(RequestOptions.explicit(b), () -> {
                    assertBytes(Frame.envelope(frame, b, null), Frame.envelope(frame, "worker"));
                    return null;
                });
                Telemetry.call(RequestOptions.ROOT, () -> {
                    assertBytes(frame, Frame.envelope(frame, "worker"));
                    return null;
                });
                assertBytes(Frame.envelope(frame, a, null), Frame.envelope(frame, "worker"));
                assertBytes(frame, Frame.envelope(frame, "old-worker"));
                return null;
            });
            assertBytes(frame, Frame.envelope(frame, "worker"));
            Telemetry.configure(java.util.Set.of(), null);
        });
        check("broker request properties survive disabled tracing without ambient inheritance", () -> {
            Telemetry.configure(Set.of(), null);
            byte[] frame = byName.get("data.range_request");
            String broker = "{\"url\":\"http://localhost/broker\",\"request\":{\"csp\":\"aws\",\"bucket\":\"bucket\",\"region\":\"us-west-2\",\"roleArn\":\"fixture\"},\"origin\":{\"endpoint\":\"storage.example\",\"region\":\"us-west-2\"}}";
            RequestOptions options = RequestOptions.ROOT.withCredentialBroker(broker);
            RequestOptions.call(options, () -> {
                byte[] encoded = Frame.envelope(frame, "worker");
                assertEquals(4, encoded[2] & 255, "credential protocol version");
                Frame.decode(encoded);
                java.nio.ByteBuffer bytes = java.nio.ByteBuffer.wrap(encoded);
                int metadataLength = bytes.getShort(16) & 65535;
                assertEquals(6, encoded[18] & 255, "broker property key");
                int jsonLength = bytes.getShort(19) & 65535;
                assertEquals(broker, new String(encoded, 21, jsonLength, StandardCharsets.UTF_8), "broker JSON");
                assertBytes(java.util.Arrays.copyOfRange(frame, 16, frame.length),
                        java.util.Arrays.copyOfRange(encoded, 18 + metadataLength, encoded.length));
                RequestOptions.call(RequestOptions.INHERIT, () -> {
                    assertBytes(frame, Frame.envelope(frame, "worker"));
                    return null;
                });
                assertEquals(4, Frame.envelope(frame, "worker")[2] & 255, "outer options restored");
                return null;
            });
            assertBytes(frame, Frame.envelope(frame, "worker"));
        });
        check("known and resolved object sizes reach versioned reads", () -> {
            try (PoolPeer peer = new PoolPeer();
                    TalonClient client = TalonClient.connect(peer.address(), 1024)) {
                assertBytes(new byte[] {42}, client.read("s3://bucket/key", "v1", 21, 20, 9, RequestOptions.INHERIT));
                assertEquals(0, peer.statCalls.get(), "known stat avoids coordinator stat");
                assertBytes(new byte[] {42}, client.read("s3://bucket/key", 0, 1, RequestOptions.INHERIT));
                assertEquals(List.of(21L, 1L), peer.readSizes, "total size forwarded in both paths");
                assertBytes(new byte[0], client.read("s3://bucket/key", "v1", 21, 21, 1, RequestOptions.INHERIT));
                assertEquals(2, peer.readSizes.size(), "EOF completes without worker request");
            }
        });
        check("Broker properties reach implicit stat, reads, list and load over TCP", () -> {
            Telemetry.configure(Set.of(), null);
            String broker = "{\"url\":\"http://localhost/broker\",\"request\":{\"csp\":\"aws\",\"bucket\":\"bucket\",\"region\":\"us-west-2\",\"roleArn\":\"fixture\"},\"origin\":{\"endpoint\":\"storage.example\",\"region\":\"us-west-2\"}}";
            RequestOptions options = RequestOptions.ROOT.withCredentialBroker(broker);
            try (PoolPeer peer = new PoolPeer();
                    TalonClient client = TalonClient.connect(peer.address(), 1024)) {
                assertEquals("v1", client.stat("s3://bucket/key", options).version(), "URI stat");
                assertBytes(new byte[] {42}, client.read("s3://bucket/key", 0, 1, options));
                assertBytes(new byte[] {42}, client.read("s3://bucket/key", "v1", 1, 0, 1, options));
                assertEquals(List.of(), client.list("s3/bucket", options), "list");
                client.load(new LoadRequest("s3://bucket/key", "v1", 1), options);
                client.batchLoad(List.of(new LoadRequest("s3://bucket/key", "v1", 1)), options);
                client.stat("s3://bucket/key", RequestOptions.INHERIT);
                assertEquals(List.of(broker, broker, broker, broker, broker, broker, broker, "STATIC"),
                        peer.credentialProperties, "all object RPCs keep the selected configuration");
            }
        });
        check("dynamic batch LOAD groups buckets independently on the same worker", () -> {
            RequestOptions options = RequestOptions.ROOT.withCredentialBroker(
                    "{\"url\":\"http://localhost/broker\",\"request\":{\"csp\":\"aws\",\"region\":\"us-west-2\",\"roleArn\":\"fixture\"},\"origin\":{\"endpoint\":\"storage.example\",\"region\":\"us-west-2\"}}");
            List<LoadRequest> files = List.of(
                    new LoadRequest("s3://alpha/one", "v1", 1),
                    new LoadRequest("s3://bravo/two", "v1", 1),
                    new LoadRequest("s3://alpha/three", "v1", 1));
            for (boolean dynamic : List.of(true, false)) {
                try (PoolPeer peer = new PoolPeer();
                        TalonClient client = TalonClient.connect(peer.address(), 8)) {
                    client.batchLoad(files, dynamic ? options : RequestOptions.ROOT);
                    assertEquals(dynamic ? List.of(2, 1) : List.of(3), peer.loadCounts, "scope-specific frame grouping");
                    assertEquals(dynamic ? List.of(List.of("alpha", "alpha"), List.of("bravo"))
                                    : List.of(List.of("alpha", "bravo", "alpha")),
                            peer.loadBuckets, "each dynamic frame has exactly one bucket");
                }
            }
        });
        check("Broker network budgets apply to new and reused sockets without changing static requests", () -> {
            try (ServerSocket listener = new ServerSocket(0, 1, java.net.InetAddress.getLoopbackAddress())) {
                ExecutorService peer = Executors.newSingleThreadExecutor();
                Future<Socket> accepted = peer.submit(listener::accept);
                Class<?> poolType = Class.forName("io.milvus.talon.TalonClient$ConnectionPool");
                java.lang.reflect.Constructor<?> constructor = poolType.getDeclaredConstructor(int.class);
                constructor.setAccessible(true);
                Object pool = constructor.newInstance(1);
                Class<?> function = Class.forName("io.milvus.talon.TalonClient$IoFunction");
                List<Socket> sockets = new ArrayList<>();
                Object inspect = java.lang.reflect.Proxy.newProxyInstance(function.getClassLoader(), new Class<?>[]{function}, (proxy, method, values) -> {
                    Socket socket = (Socket) values[0];
                    sockets.add(socket);
                    return socket.getSoTimeout();
                });
                java.lang.reflect.Method exchange = poolType.getDeclaredMethod("exchange", String.class, boolean.class, Long.class, function);
                exchange.setAccessible(true);
                RequestOptions options = RequestOptions.ROOT.withCredentialBroker(
                        "{\"url\":\"http://localhost/broker\",\"request\":{},\"origin\":{\"endpoint\":\"storage.example\"}}");
                try {
                    RequestOptions.call(options, () -> {
                        assertEquals(132_700, RequestOptions.requestTimeoutMillis(120_000), "single LOAD budget preserved");
                        assertEquals(1_812_700, RequestOptions.requestTimeoutMillis(1_800_000), "longer batch LOAD budget preserved");
                        return null;
                    });
                    for (boolean worker : List.of(false, true)) {
                        Telemetry.IOCall<Integer> timeout = () -> {
                            try { return (Integer) invoke(exchange, pool, "127.0.0.1:" + listener.getLocalPort(), worker, null, inspect); }
                            catch (Exception failure) { throw new IOException(failure); }
                        };
                        assertEquals(42_700, RequestOptions.call(options, timeout), "Broker reply budget");
                        assertEquals(30_000, RequestOptions.call(RequestOptions.ROOT, timeout), "static reply budget");
                    }
                    assertTrue(sockets.stream().allMatch(socket -> socket == sockets.get(0)), "same pooled socket used across credential modes");
                } finally {
                    java.lang.reflect.Method close = poolType.getDeclaredMethod("close");
                    close.setAccessible(true);
                    invoke(close, pool);
                    try { accepted.get(5, TimeUnit.SECONDS).close(); }
                    finally { peer.shutdownNow(); }
                }
            }
        });
        check("incompatible control schemas fail before decoding tags", () -> {
            for (int schema : new int[] {0, 1, 2, 3, 4, 5, 8}) {
                boolean rejected = false;
                try {
                    Messages.decodeBody(new Bincode.Writer().u16(schema).variant(0).toBytes());
                } catch (ProtocolException expected) { rejected = true; }
                assertTrue(rejected, "schema " + schema + " must be rejected");
            }
        });
        check("discovery respects advertised lifetime and thirty second cap", () -> {
            for (long[] limits : new long[][] {{0, 0}, {50, 50}, {30_000, 30_000}, {60_000, 30_000}}) {
                byte[] body = new Bincode.Writer().u64(1).u64(2).u64(limits[0]).u8(0).u8(0).u64(0).toBytes();
                Messages.Discovery view = readDiscoveryFields(body);
                assertEquals(limits[1], view.validForMs(), "discovery lifetime");
            }
        });
        check("client zone accepts 256 UTF-8 bytes and rejects oversized or malformed values", () -> {
            String boundary = "界".repeat(85) + "a";
            assertEquals(boundary, readDiscoveryFields(zoneFields().string(boundary).u64(0).toBytes()).clientZone(),
                    "256 UTF-8 bytes");
            rejectClientZone(zoneFields().string(boundary + "b").u64(0), "exceeds 256 UTF-8 bytes");
            rejectClientZone(zoneFields().u64(2).u8(0xc3).u8(0x28).u64(0), "not valid UTF-8");
        });
        check("membership preserves offline and conflicting logical owners", () -> {
            Bincode.Writer w = new Bincode.Writer().u64(1).u64(2).u64(500).u8(0).u8(0).u64(2);
            w.string("offline").u8(1).string("zone-a").u8(0).variant(0);
            w.string("conflict").u8(0).u8(0).variant(1);
            List<Messages.DiscoveredWorker> nodes = readDiscoveryFields(w.toBytes()).workers();
            assertEquals(2, nodes.size(), "logical member count");
            assertEquals("offline", nodes.get(0).id(), "offline id");
            assertEquals("conflict", nodes.get(1).id(), "conflict id");
            assertTrue(nodes.get(0).address() == null, "offline address");
            assertTrue(nodes.get(1).address() == null, "conflict address");
        });
        frameHeaderDecodes(byName);
        frameHeaderEncodesIdentically(byName);
        zeroLengthPayloadIsNotEof(byName);
        placementResponseDecodes(byName);
        emptyOwnersDecodesAsEmptyList(byName);
        membershipListDecodes(byName);
        objectStatSurvivesValuesAbove2Pow32(byName);
        objectListPreservesMultiByteUtf8(byName);
        placementLookupEncodesIdentically(byName);
        membershipQueryEncodesIdentically(byName);
        localPlacementMatchesRust();
        statObjectEncodesIdentically(byName);
        listObjectsEncodesEmptyPrefix(byName);
        versionedRangeEncodesIdentically(byName);
        errorResponseIsFlaggedAndCarriesAMessage(byName);
        connectionPooling();
        loadBindings(byName);
        loadDeadlines();

        System.out.println();
        if (failures.isEmpty()) {
            System.out.println("conformance: " + passed + " passed");
            return;
        }
        System.out.println("conformance: " + passed + " passed, " + failures.size() + " FAILED");
        failures.forEach(f -> System.out.println("  " + f));
        System.exit(1);
    }

    // --- the checks --------------------------------------------------------

    private static Messages.Discovery readDiscoveryFields(byte[] fields) {
        return Messages.readDiscovery(new Messages.Response(7, Messages.TAG_MEMBERSHIP_LIST, new Bincode.Reader(fields)));
    }

    private static Bincode.Writer zoneFields() {
        return new Bincode.Writer().u64(1).u64(2).u64(500).u8(1).u8(1);
    }

    private static void rejectClientZone(Bincode.Writer fields, String diagnostic) {
        try {
            readDiscoveryFields(fields.toBytes());
            throw new AssertionError("malformed client zone accepted");
        } catch (ProtocolException expected) {
            assertTrue(expected.getMessage().contains(diagnostic), "zone diagnostic");
        }
    }

    private static void loadBindings(Map<String, byte[]> vectors) {
        check("LOAD encodings match Rust vectors", () -> {
            assertCompatibleControl(vectors.get("control.load_block"), Messages.loadBlock(7,
                    new Messages.LoadBlock(new BlockId(new ObjectId(ObjectId.Backend.AZURE, "container", "path/to/object"), 16, 8, "v1"), 1)));
            assertCompatibleControl(vectors.get("control.batch_load"), Messages.batchLoad(8, List.of(
                    new Messages.LoadBlock(new BlockId(new ObjectId(ObjectId.Backend.AZURE, "container", "a"), 0, 8, "v1"), 8),
                    new Messages.LoadBlock(new BlockId(new ObjectId(ObjectId.Backend.AZURE, "container", "b"), 8, 8, "v2"), 3))));
        });
        check("batch failures decode Rust vector and reject malformed indices", () -> {
            byte[] vector = vectors.get("control.batch_load_result");
            Messages.Response reply = Messages.decodeBody(java.util.Arrays.copyOfRange(vector, Frame.HEADER_LEN, vector.length));
            assertEquals(List.of(new Messages.LoadBlockFailure(1, "origin unavailable")), Messages.loadFailures(reply, 2), "Rust failure vector");
            for (int[] indices : List.of(new int[]{2}, new int[]{0, 0}, new int[]{1, 0})) {
                Bincode.Writer body = new Bincode.Writer().u16(Messages.CONTROL_SCHEMA_VERSION)
                        .variant(Messages.TAG_BATCH_LOAD_RESULT).u64(indices.length);
                for (int index : indices) body.u32(index).string("error");
                boolean rejected = false;
                try { Messages.loadFailures(Messages.decodeBody(body.toBytes()), 2); }
                catch (ProtocolException expected) { rejected = true; }
                assertTrue(rejected, "invalid failure indices rejected");
            }
        });
        check("partial batch failure list deduplicates files across frames", () -> {
            try (PoolPeer peer = new PoolPeer(); TalonClient client = TalonClient.connect(peer.address(), 8)) {
                List<LoadRequest> requests = List.of(
                    new LoadRequest("s3://bucket/good", "v1", 8),
                    new LoadRequest("s3://bucket/bad", "v1", 1025 * 8),
                    new LoadRequest("s3://bucket/bad", "v2", 0),
                    new LoadRequest("s3://bucket/bad", "v2", 8),
                    new LoadRequest("s3://bucket/good", "v1", 8));
                boolean failed = false;
                try { client.batchLoad(requests, RequestOptions.INHERIT); }
                catch (BatchLoadException error) {
                    assertEquals(List.of(new LoadFailure(1, false, "origin failure"), new LoadFailure(3, false, "origin failure")), error.failedFiles(), "failed input files");
                    failed = true;
                }
                assertTrue(failed, "batch reported partial failure");
                assertEquals(1028, peer.loaded.size(), "continues after failed frame");
                assertEquals(List.of(1024, 4), peer.loadCounts, "still protocol batching");
            }
        });
        check("LOAD and batch LOAD preserve sizes, versions and protocol batching", () -> {
            try (PoolPeer peer = new PoolPeer(); TalonClient client = TalonClient.connect(peer.address(), 8)) {
                assertEquals(new LoadResult(9, 2), client.load("s3://bucket/file", "v1", 9, RequestOptions.INHERIT), "single result");
                List<LoadRequest> requests = new ArrayList<>();
                for (int i = 0; i < 1025; i++) requests.add(new LoadRequest("s3://bucket/file-" + i, "v2", 3));
                requests.add(new LoadRequest("s3://bucket/empty", "v3", 0));
                List<LoadResult> results = client.batchLoad(requests, RequestOptions.INHERIT);
                assertEquals(1026, results.size(), "result count");
                assertEquals(new LoadResult(0, 0), results.get(1025), "empty file result");
                assertTrue(results.subList(0, 1025).stream().allMatch(r -> r.equals(new LoadResult(3, 1))), "ordered results");
                assertEquals(List.of(0, 0, 1024, 1), peer.loadCounts, "two single frames then two batch frames");
                assertEquals(List.of(8L, 1L), peer.loaded.subList(0, 2).stream().map(Messages.LoadBlock::length).toList(), "short tail");
                assertTrue(peer.loaded.subList(2, 1027).stream().allMatch(b -> b.block().version().equals("v2") && b.length() == 3), "version and size preserved");
                assertEquals(0, peer.statCalls.get(), "no HEAD/stat");
            }
        });
        check("batch LOAD splits by encoded bytes", () -> {
            try (PoolPeer peer = new PoolPeer(); TalonClient client = TalonClient.connect(peer.address(), 8)) {
                client.batchLoad(List.of(new LoadRequest("s3://bucket/" + "x".repeat(600_000), "v1", 16)), RequestOptions.INHERIT);
                assertEquals(List.of(1, 1), peer.loadCounts, "frame byte limit");
            }
        });
        check("empty LOAD is local and invalid input is rejected", () -> {
            try (TalonClient client = TalonClient.connect("127.0.0.1:1", 8)) {
                assertEquals(List.of(), client.batchLoad(List.of(), RequestOptions.INHERIT), "empty batch");
                assertEquals(new LoadResult(0, 0), client.load("s3://bucket/empty", "v1", 0, RequestOptions.INHERIT), "empty object");
                boolean rejected = false;
                try { client.load("s3://bucket/file", "v1", Long.MAX_VALUE, RequestOptions.INHERIT); }
                catch (IllegalArgumentException expected) { rejected = true; }
                assertTrue(rejected, "overflow before network I/O");
            }
        });
        check("LOAD refusals and malformed acknowledgements are not retried", () -> {
            for (boolean malformed : List.of(false, true)) {
                try (PoolPeer peer = new PoolPeer(); TalonClient client = TalonClient.connect(peer.address(), 8)) {
                    client.load("s3://bucket/file", "v1", 1, RequestOptions.INHERIT); // Prime a reused socket.
                    peer.rejectLoad = !malformed;
                    peer.wrongLoadRequestId = malformed;
                    boolean failed = false;
                    try { client.batchLoad(List.of(new LoadRequest("s3://bucket/file", "v1", 1)), RequestOptions.INHERIT); }
                    catch (BatchLoadException error) {
                        assertEquals(1, error.failedFiles().size(), "one unknown file");
                        assertTrue(error.failedFiles().get(0).uncertain(), "legacy refusal or malformed reply is unconfirmed");
                        assertEquals(malformed, error.getCause() instanceof ProtocolException, "cause preserved");
                        failed = true;
                    }
                    assertTrue(failed, "failure propagated");
                    assertEquals(List.of(0, 1), peer.loadCounts, "no refusal replay");
                }
            }
        });
        check("LOAD refuses offline and conflicting owners", () -> {
            for (int state : List.of(0, 1)) {
                try (PoolPeer peer = new PoolPeer(); TalonClient client = TalonClient.connect(peer.address(), 8)) {
                    peer.workerState = state;
                    boolean failed = false;
                    try { client.batchLoad(List.of(new LoadRequest("s3://bucket/file", "v1", 1)), RequestOptions.INHERIT); }
                    catch (BatchLoadException error) {
                        assertEquals(TalonException.Code.UNAVAILABLE, ((TalonException) error.getCause()).code(), "availability");
                        assertEquals(0, error.failedFiles().get(0).index(), "unknown input");
                        assertTrue(error.failedFiles().get(0).uncertain(), "offline completion unknown");
                        failed = true;
                    }
                    assertTrue(failed, "unavailable owner rejected");
                    assertTrue(peer.loadCounts.isEmpty(), "no LOAD dispatch");
                }
            }
        });
    }

    private static void loadDeadlines() {
        check("LOAD exchange deadline interrupts a blocked socket write", () -> {
            try (ServerSocket listener = new ServerSocket(0, 1, java.net.InetAddress.getLoopbackAddress())) {
                listener.setReceiveBufferSize(1024);
                ExecutorService peer = Executors.newSingleThreadExecutor();
                Future<Socket> accepted = peer.submit(listener::accept);
                try {
                    Class<?> poolType = Class.forName("io.milvus.talon.TalonClient$ConnectionPool");
                    java.lang.reflect.Constructor<?> constructor = poolType.getDeclaredConstructor(int.class);
                    constructor.setAccessible(true);
                    Object pool = constructor.newInstance(1);
                    Class<?> function = Class.forName("io.milvus.talon.TalonClient$IoFunction");
                    AtomicInteger writesCompleted = new AtomicInteger();
                    Object write = java.lang.reflect.Proxy.newProxyInstance(function.getClassLoader(), new Class<?>[]{function}, (proxy, method, args) -> {
                        Socket socket = (Socket) args[0];
                        socket.setSendBufferSize(1024);
                        socket.getOutputStream().write(new byte[1 << 20]);
                        writesCompleted.incrementAndGet();
                        return null;
                    });
                    java.lang.reflect.Method exchange = poolType.getDeclaredMethod("exchange", String.class, boolean.class, Long.class, function);
                    exchange.setAccessible(true);
                    long start = System.nanoTime();
                    try {
                        invoke(exchange, pool, "127.0.0.1:" + listener.getLocalPort(), false,
                                start + TimeUnit.MILLISECONDS.toNanos(300), write);
                        throw new AssertionError("write was not interrupted");
                    } catch (TalonException expected) {
                        assertEquals(TalonException.Code.TIMEOUT, expected.code(), "write timeout classification");
                    }
                    assertEquals(0, writesCompleted.get(), "deadline interrupted write, not a later read");
                    assertTrue(System.nanoTime() - start < TimeUnit.SECONDS.toNanos(1), "write deadline bounded");
                } finally {
                    try { accepted.get(5, TimeUnit.SECONDS).close(); }
                    finally { peer.shutdownNow(); }
                }
            }
        });
        check("LOAD deadline bounds fragmented headers and bodies", () -> {
            for (boolean batch : List.of(false, true)) {
                for (boolean header : List.of(false, true)) {
                    try (PoolPeer peer = new PoolPeer(); TalonClient client = TalonClient.connect(peer.address(), 8)) {
                        client.load("s3://bucket/file", "v1", 1, RequestOptions.INHERIT);
                        peer.slowLoadHeader = header;
                        peer.loadByteDelayMs = 100;
                        long start = System.nanoTime();
                        try {
                            sendLoadWithDeadline(client, batch, start + TimeUnit.MILLISECONDS.toNanos(500));
                            throw new AssertionError("late LOAD reply accepted");
                        } catch (TalonException expected) {
                            assertEquals(TalonException.Code.TIMEOUT, expected.code(), "absolute deadline classification");
                        }
                        assertTrue(System.nanoTime() - start < TimeUnit.MILLISECONDS.toNanos(900), "deadline must not reset for each byte");
                        assertEquals(2, peer.loadCounts.size(), "timeout never retries the request");
                        peer.loadByteDelayMs = 0;
                        assertEquals(new LoadResult(1, 1), client.load("s3://bucket/file", "v1", 1, RequestOptions.INHERIT), "capacity released and a healthy connection used");
                    }
                }
            }
        });
        check("batch timeout preserves completed and empty files", () -> {
            try (PoolPeer peer = new PoolPeer(); TalonClient client = TalonClient.connect(peer.address(), 8)) {
                peer.slowLoadAfter = 1;
                peer.loadByteDelayMs = 100;
                List<LoadRequest> files = new ArrayList<>();
                for (int i = 0; i < 1025; i++) files.add(new LoadRequest("s3://bucket/file-" + i, "v1", 1));
                files.add(new LoadRequest("s3://bucket/empty", "v1", 0));
                try {
                    loadWithDeadline(client, files, System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(500));
                    throw new AssertionError("late batch reply accepted");
                } catch (BatchLoadException expected) {
                    assertEquals(TalonException.Code.TIMEOUT, ((TalonException) expected.getCause()).code(), "timeout cause");
                    assertEquals(1, expected.failedFiles().size(), "only unfinished file fails");
                    assertEquals(1024, expected.failedFiles().get(0).index(), "completed frame preserved");
                    assertTrue(expected.failedFiles().get(0).uncertain(), "late reply remains unconfirmed");
                }
            }
        });
        check("LOAD overall deadline bounds initial background discovery wait", () -> {
            try (PoolPeer peer = new PoolPeer()) {
                peer.discoveryArrived = new CountDownLatch(1);
                peer.discoveryRelease = new CountDownLatch(1);
                try (TalonClient client = TalonClient.connect(peer.address(), 8)) {
                    assertTrue(peer.discoveryArrived.await(5, TimeUnit.SECONDS), "background discovery starts without LOAD");
                    expectBatchTimeout(client, 200);
                    assertTrue(peer.loadCounts.isEmpty(), "initial discovery is still pending");
                    peer.discoveryRelease.countDown();
                    assertEquals(new LoadResult(1, 1), client.load("s3://bucket/file", "v1", 1, RequestOptions.INHERIT), "background initialization survives request timeout");
                } finally { peer.discoveryRelease.countDown(); }
            }
        });
        check("initial discovery preserves protocol errors and recovers in the background", () -> {
            for (int schema : new int[] {5, Messages.MIN_CONTROL_SCHEMA_VERSION, Messages.CONTROL_SCHEMA_VERSION}) {
                try (PoolPeer peer = new PoolPeer()) {
                    peer.discoverySchema = schema;
                    if (schema == Messages.CONTROL_SCHEMA_VERSION) peer.workerState = 3;
                    String diagnostic = switch (schema) {
                        case Messages.CONTROL_SCHEMA_VERSION -> "invalid discovered member";
                        case Messages.MIN_CONTROL_SCHEMA_VERSION -> "control reply schema mismatch: expected 7, got 6";
                        default -> "control schema " + schema;
                    };
                    try (TalonClient client = TalonClient.connect(peer.address(), 8)) {
                        try {
                            client.read("s3://bucket/file", "v1", 1, 0, 1, RequestOptions.INHERIT);
                            throw new AssertionError("malformed discovery accepted by read");
                        } catch (ProtocolException expected) {
                            assertTrue(expected.getMessage().contains(diagnostic), "read preserves protocol diagnostic");
                        }
                        try {
                            client.load("s3://bucket/file", "v1", 1, RequestOptions.INHERIT);
                            throw new AssertionError("malformed discovery accepted by LOAD");
                        } catch (ProtocolException expected) {
                            assertTrue(expected.getMessage().contains(diagnostic), "LOAD preserves protocol diagnostic");
                        }
                        try {
                            client.batchLoad(List.of(new LoadRequest("s3://bucket/file", "v1", 1)), RequestOptions.INHERIT);
                            throw new AssertionError("malformed discovery accepted by batch LOAD");
                        } catch (BatchLoadException expected) {
                            assertTrue(expected.getCause() instanceof ProtocolException, "batch preserves protocol cause");
                            assertTrue(expected.getCause().getMessage().contains(diagnostic), "batch preserves protocol diagnostic");
                        }
                        assertTrue(peer.loadCounts.isEmpty(), "failed discovery does not dispatch LOAD");
                        assertEquals(0, peer.dataAccepts.get(), "failed discovery does not dispatch reads");
                        peer.discoverySchema = Messages.CONTROL_SCHEMA_VERSION;
                        peer.workerState = 2;
                        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
                        boolean recovered = false;
                        while (System.nanoTime() < until) {
                            try {
                                assertBytes(new byte[] {42}, client.read("s3://bucket/file", "v1", 1, 0, 1, RequestOptions.INHERIT));
                                recovered = true;
                                break;
                            } catch (ProtocolException expected) { Thread.sleep(5); }
                        }
                        assertTrue(recovered, "background refresh recovers from a protocol error");
                    }
                }
            }
        });
        check("background discovery publishes availability without blocking requests", () -> {
            try (PoolPeer peer = new PoolPeer()) {
                peer.discoveryValidityMs = 100;
                try (TalonClient client = TalonClient.connect(peer.address(), 8)) {
                    client.load("s3://bucket/file", "v1", 1, RequestOptions.INHERIT);
                    peer.discoveryRelease = new CountDownLatch(1);
                    peer.discoveryArrived = new CountDownLatch(1);
                    assertTrue(peer.discoveryArrived.await(2, TimeUnit.SECONDS), "idle timer refreshes without requests");
                    Thread.sleep(150); // Exceed the advertised age while discovery remains blocked.
                    int queries = peer.discoveryCalls.get();
                    for (int i = 0; i < 10; i++) assertBytes(new byte[] {42}, client.read("s3://bucket/file", "v1", 1, 0, 1, RequestOptions.INHERIT));
                    client.load("s3://bucket/file", "v1", 1, RequestOptions.INHERIT);
                    client.batchLoad(List.of(new LoadRequest("s3://bucket/file", "v1", 1)), RequestOptions.INHERIT);
                    assertEquals(queries, peer.discoveryCalls.get(), "foreground never requests discovery");
                    peer.workerState = 0;
                    peer.discoveryRelease.countDown();
                    long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
                    boolean offline = false;
                    while (System.nanoTime() < until) {
                        try { client.read("s3://bucket/file", "v1", 1, 0, 1, RequestOptions.INHERIT); }
                        catch (TalonException expected) {
                            assertEquals(TalonException.Code.UNAVAILABLE, expected.code(), "offline classification");
                            offline = true; break;
                        }
                        Thread.sleep(5);
                    }
                    assertTrue(offline, "background publishes offline owner");
                    int loads = peer.loadCounts.size();
                    try { client.load("s3://bucket/file", "v1", 1, RequestOptions.INHERIT); throw new AssertionError("offline LOAD accepted"); }
                    catch (TalonException expected) { assertEquals(TalonException.Code.UNAVAILABLE, expected.code(), "offline LOAD"); }
                    assertEquals(loads, peer.loadCounts.size(), "offline owner is not contacted");
                    peer.discoveryRelease = new CountDownLatch(1);
                    peer.discoveryArrived = new CountDownLatch(1);
                    assertTrue(peer.discoveryArrived.await(2, TimeUnit.SECONDS), "next refresh is independently scheduled");
                    java.lang.reflect.Field executorField = TalonClient.class.getDeclaredField("discoveryExecutor");
                    executorField.setAccessible(true);
                    java.util.concurrent.ExecutorService executor = (java.util.concurrent.ExecutorService) executorField.get(client);
                    client.close();
                    assertTrue(executor.awaitTermination(1, TimeUnit.SECONDS), "close cancels stalled discovery I/O and stops its thread");
                } finally { peer.discoveryRelease.countDown(); }
            }
        });
        check("completed LOAD cancels its timer before connection reuse", () -> {
            try (PoolPeer peer = new PoolPeer(); TalonClient client = TalonClient.connect(peer.address(), 8)) {
                client.load("s3://bucket/file", "v1", 1, RequestOptions.INHERIT);
                sendLoadWithDeadline(client, true, System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(200));
                int connections = peer.accepts.get();
                peer.loadByteDelayMs = 30;
                sendLoadWithDeadline(client, true, System.nanoTime() + TimeUnit.SECONDS.toNanos(2));
                assertEquals(connections, peer.accepts.get(), "old timer did not close or retry reused connection");
            }
        });
    }

    private static void expectBatchTimeout(TalonClient client, long millis) throws Exception {
        long start = System.nanoTime();
        try {
            loadWithDeadline(client, List.of(new LoadRequest("s3://bucket/file", "v1", 1)),
                    start + TimeUnit.MILLISECONDS.toNanos(millis));
            throw new AssertionError("deadline was not enforced");
        } catch (BatchLoadException expected) {
            assertEquals(TalonException.Code.TIMEOUT, ((TalonException) expected.getCause()).code(), "discovery timeout cause");
            assertTrue(expected.failedFiles().get(0).uncertain(), "undispatched file is unconfirmed");
        }
        assertTrue(System.nanoTime() - start < TimeUnit.SECONDS.toNanos(1), "overall deadline bounded discovery");
    }

    // Inject short absolute deadlines into the real LOAD paths; production budgets stay unchanged.
    private static void sendLoadWithDeadline(TalonClient client, boolean batch, long deadline) throws Exception {
        java.lang.reflect.Method membership = TalonClient.class.getDeclaredMethod("membership");
        membership.setAccessible(true);
        Object snapshot = invoke(membership, client);
        java.lang.reflect.Method placement = snapshot.getClass().getDeclaredMethod("placement");
        placement.setAccessible(true);
        java.lang.reflect.Method send = TalonClient.class.getDeclaredMethod("sendLoad", Placement.Table.class, List.class, boolean.class, long.class);
        send.setAccessible(true);
        invoke(send, client, invoke(placement, snapshot), List.of(new Messages.LoadBlock(
                new BlockId(ObjectId.parse("s3://bucket/file"), 0, 8, "v1"), 1)), batch, deadline);
    }

    private static void loadWithDeadline(TalonClient client, List<LoadRequest> files, long deadline) throws Exception {
        java.lang.reflect.Method load = TalonClient.class.getDeclaredMethod("loadFiles", List.class, boolean.class, long.class);
        load.setAccessible(true);
        invoke(load, client, files, true, deadline);
    }

    private static Object invoke(java.lang.reflect.Method method, Object target, Object... args) throws Exception {
        try { return method.invoke(target, args); }
        catch (java.lang.reflect.InvocationTargetException failure) {
            if (failure.getCause() instanceof Exception cause) throw cause;
            if (failure.getCause() instanceof Error cause) throw cause;
            throw failure;
        }
    }

    private static void localPlacementMatchesRust() {
        check("client-side Maglev ranking matches Rust", () -> {
            BlockId block =
                    new BlockId(
                            new ObjectId(
                                    ObjectId.Backend.S3,
                                    "datasets",
                                    "training/part-0001"),
                            268_435_456L,
                            256 << 20,
                            "etag-v7");
            List<NodeInfo> nodes =
                    Arrays.asList(
                            new NodeInfo("worker-a", "10.0.0.1:7001", true),
                            new NodeInfo("worker-b", "10.0.0.2:7001", true),
                            new NodeInfo("worker-c", "10.0.0.3:7001", true));
            List<NodeInfo> ranked = Placement.rank(block, nodes, 3);
            assertEquals("worker-c", ranked.get(0).id(), "primary");
            assertEquals("worker-a", ranked.get(1).id(), "secondary");
            assertEquals("worker-b", ranked.get(2).id(), "tertiary");
            assertEquals("worker-c", Placement.rank(block, nodes, 1).get(0).id(), "top one");
            List<NodeInfo> topTwo = Placement.rank(block, nodes, 2);
            assertEquals("worker-c", topTwo.get(0).id(), "top-two primary");
            assertEquals("worker-a", topTwo.get(1).id(), "top-two secondary");
        });
    }

    /** A header decodes to the fields the generator encoded. */
    private static void frameHeaderDecodes(Map<String, byte[]> v) {
        check("frame_header decodes", () -> {
            Frame f = Frame.decode(v.get("frame_header.get_range"));
            assertEquals(Frame.MsgType.GET_RANGE, f.type(), "type");
            assertEquals(7, f.requestId(), "requestId");
            assertEquals(42, f.length(), "length");
            assertTrue(!f.isError(), "should not be flagged as an error");
        });
    }

    /** Encoding reproduces the reference bytes exactly. */
    private static void frameHeaderEncodesIdentically(Map<String, byte[]> v) {
        check("frame_header round-trips byte-exactly", () -> {
            byte[] expected = v.get("frame_header.get_range");
            byte[] actual = new Frame(Frame.MsgType.GET_RANGE, 0, 7, 42).encode();
            assertBytes(expected, actual);
        });
    }

    /**
     * A zero-length payload is legal. A decoder that treats it as EOF hangs or
     * drops a valid frame.
     */
    private static void zeroLengthPayloadIsNotEof(Map<String, byte[]> v) {
        check("zero-length payload is a valid frame", () -> {
            Frame f = Frame.decode(v.get("frame_header.zero_length"));
            assertEquals(0, f.length(), "length");
            assertEquals(Frame.MsgType.PING, f.type(), "type");
        });
    }

    private static void placementResponseDecodes(Map<String, byte[]> v) {
        check("PlacementResponse decodes owners and epoch", () -> {
            Messages.Response r = body(v.get("control.placement_response"));
            assertEquals(Messages.TAG_PLACEMENT_RESPONSE, r.tag, "variant tag");
            Placement p = Messages.readPlacementResponse(r.body);
            assertEquals(Arrays.asList("worker-a", "worker-b"), p.owners(), "owners");
            assertEquals(42L, p.epoch(), "epoch");
        });
    }

    /** An empty Vec is a u64 zero, not an absent field. */
    private static void emptyOwnersDecodesAsEmptyList(Map<String, byte[]> v) {
        check("empty owners decodes as an empty list", () -> {
            Messages.Response r = body(v.get("control.placement_response.empty_owners"));
            Placement p = Messages.readPlacementResponse(r.body);
            assertEquals(0, p.owners().size(), "owner count");
            assertEquals(0L, p.epoch(), "epoch");
        });
    }

    private static void membershipListDecodes(Map<String, byte[]> v) {
        check("MembershipList decodes node id, address, and state in both schemas", () -> {
            for (String name : List.of("control.membership_list", "control.membership_list_v6")) {
                Messages.Response r = body(v.get(name));
                assertEquals(Messages.TAG_MEMBERSHIP_LIST, r.tag, "variant tag");
                Messages.Discovery view = Messages.readDiscovery(r);
                assertTrue(!view.zoneAffinity() && view.clientZone() == null, "no affinity hints");
                List<Messages.DiscoveredWorker> nodes = view.workers();
                assertEquals(1, nodes.size(), "node count");
                assertEquals("worker-a", nodes.get(0).id(), "id");
                assertEquals("10.0.0.1:7001", nodes.get(0).address(), "address");
                assertEquals(2, nodes.get(0).state(), "serving");
            }
        });
    }

    /**
     * The case a u32-reading decoder gets wrong silently: a size above 2^32
     * truncates rather than failing.
     */
    private static void objectStatSurvivesValuesAbove2Pow32(Map<String, byte[]> v) {
        check("ObjectStat size above 2^32 is not truncated", () -> {
            Messages.Response r = body(v.get("control.object_stat.large_size"));
            assertEquals(Messages.TAG_OBJECT_STAT, r.tag, "variant tag");
            long size = r.body.u64();
            assertEquals(5_000_000_000L, size, "size");
            assertEquals("0x8DABCDEF", r.body.string(), "version");
        });
    }

    /** Length prefixes count bytes; a char-counting decoder desynchronises here. */
    private static void objectListPreservesMultiByteUtf8(Map<String, byte[]> v) {
        check("ObjectList preserves multi-byte UTF-8 keys", () -> {
            Messages.Response r = body(v.get("control.object_list.utf8"));
            int n = r.body.seqLen();
            assertEquals(2, n, "entry count");
            String first = r.body.string();
            long firstSize = r.body.u64();
            assertEquals("az/container/数据/文件.parquet", first, "first path");
            assertEquals(1024L, firstSize, "first size");
            // Decoding the second entry proves the first consumed exactly the
            // right number of bytes.
            assertEquals("az/container/empty", r.body.string(), "second path");
            assertEquals(0L, r.body.u64(), "second size");
            assertEquals(0, r.body.remaining(), "trailing bytes");
        });
    }

    private static void placementLookupEncodesIdentically(Map<String, byte[]> v) {
        check("PlacementLookup encodes byte-exactly", () -> {
            BlockId block =
                    new BlockId(
                            new ObjectId(ObjectId.Backend.AZURE, "container", "path/to/object"),
                            268_435_456L,
                            256 << 20,
                            "v1");
            assertCompatibleControl(v.get("control.placement_lookup"), Messages.placementLookup(1, block, 1));
        });
    }

    /** A unit variant is the tag and nothing after it. */
    private static void membershipQueryEncodesIdentically(Map<String, byte[]> v) {
        check("MembershipQuery encodes byte-exactly", () ->
                assertBytes(v.get("control.membership_query"), Messages.membershipQuery(2)));
    }

    private static void statObjectEncodesIdentically(Map<String, byte[]> v) {
        check("StatObject encodes byte-exactly", () -> {
            ObjectId object =
                    new ObjectId(ObjectId.Backend.AZURE, "container", "path/to/object");
            assertCompatibleControl(v.get("control.stat_object"), Messages.statObject(3, object));
        });
    }

    /** An empty string is a u64 zero followed by nothing. */
    private static void listObjectsEncodesEmptyPrefix(Map<String, byte[]> v) {
        check("ListObjects encodes an empty prefix byte-exactly", () ->
                assertCompatibleControl(v.get("control.list_objects.empty_prefix"), Messages.listObjects(4, "")));
    }

    private static void assertCompatibleControl(byte[] latest, byte[] encoded) {
        byte[] legacy = latest.clone();
        legacy[Frame.HEADER_LEN] = 6;
        legacy[Frame.HEADER_LEN + 1] = 0;
        assertBytes(legacy, encoded);
    }

    private static void versionedRangeEncodesIdentically(Map<String, byte[]> v) {
        check("VersionedRangeRequest encodes byte-exactly", () -> {
            ObjectId object =
                    new ObjectId(ObjectId.Backend.AZURE, "container", "path/to/object");
            assertBytes(
                    v.get("data.versioned_range_request"),
                    Messages.versionedRange(10, object, 65536, 4096, "etag-v1", 100_000L));
        });
    }

    private static void errorResponseIsFlaggedAndCarriesAMessage(Map<String, byte[]> v) {
        check("error response sets the flag and carries UTF-8", () -> {
            byte[] bytes = v.get("data.error_response");
            Frame f = Frame.decode(bytes);
            assertTrue(f.isError(), "ERROR flag should be set");
            String message =
                    new String(
                            Arrays.copyOfRange(bytes, Frame.HEADER_LEN, bytes.length),
                            StandardCharsets.UTF_8);
            assertEquals("worker is not ready", message, "error message");
        });
    }

    // --- harness -----------------------------------------------------------

    private static void connectionPooling() {
        check("connect rejects non-positive idle limits", () -> {
            for (int limit : new int[] {0, -1}) {
                try {
                    TalonClient.connect("localhost:1", 1024, limit);
                    throw new AssertionError("accepted idle limit " + limit);
                } catch (IllegalArgumentException expected) {
                    // Invalid configuration fails before any I/O.
                }
            }
        });
        check("custom idle limit, stale retry, and malformed response discard", () -> {
            try (PoolPeer peer = new PoolPeer();
                    TalonClient client = TalonClient.connect(peer.address(), 1024, 2)) {
                poolWave(client, peer, 10, false);
                poolWave(client, peer, 10, false);
                assertEquals(18, peer.dataAccepts.get(), "two idle worker connections reused");
                for (Socket socket : peer.sockets) {
                    socket.close();
                }
                assertEquals("v1", client.stat("s3://bucket/key", RequestOptions.INHERIT).version(), "fresh retry response");
                assertEquals(1, peer.statAccepts.get(), "fresh metadata connection after closing sockets");
                peer.malformedStat = true;
                try {
                    client.stat("s3://bucket/key", RequestOptions.INHERIT);
                    throw new AssertionError("malformed stat accepted");
                } catch (ProtocolException expected) {
                    // A complete frame with an invalid body must also be discarded.
                }
                peer.malformedStat = false;
                client.stat("s3://bucket/key", RequestOptions.INHERIT);
                assertEquals(2, peer.statAccepts.get(), "malformed connection was discarded");
            }
        });
        check("default idle limit is 8; concurrent reads reuse both pools", () -> {
            try (PoolPeer peer = new PoolPeer();
                    TalonClient client = TalonClient.connect(peer.address(), 1024)) {
                poolWave(client, peer, 10, false);
                client.stat("s3://bucket/key", RequestOptions.INHERIT);
                client.stat("s3://bucket/key", RequestOptions.INHERIT);
                assertEquals(11, peer.dataAccepts.get() + peer.statAccepts.get(), "ten worker connections and one metadata connection");
                poolWave(client, peer, 10, false);
                assertEquals(13, peer.dataAccepts.get() + peer.statAccepts.get(), "eight idle worker connections reused");
                poolWave(client, peer, 1, true);
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                while (!peer.sockets.isEmpty() && System.nanoTime() < deadline) {
                    Thread.sleep(5);
                }
                assertTrue(peer.sockets.isEmpty(), "close releases idle and in-flight connections");
                try {
                    client.stat("s3://bucket/key", RequestOptions.INHERIT);
                    throw new AssertionError("closed client accepted a request");
                } catch (IOException expected) {
                    // A closed pool cannot dial or accept an in-flight return.
                }
            }
        });
    }

    private static void poolWave(TalonClient client, PoolPeer peer, int count, boolean close)
            throws Exception {
        peer.arrived = new CountDownLatch(count);
        peer.release = new CountDownLatch(1);
        ExecutorService readers = Executors.newFixedThreadPool(count);
        try {
            List<Future<byte[]>> results = new ArrayList<>();
            for (int i = 0; i < count; i++) {
                results.add(readers.submit(() -> client.read("s3://bucket/key", "v1", 1, 0, 1, RequestOptions.INHERIT)));
            }
            assertTrue(peer.arrived.await(5, TimeUnit.SECONDS), "idle limit must not limit concurrency");
            if (close) {
                client.close();
            }
            peer.release.countDown();
            for (Future<byte[]> result : results) {
                assertBytes(new byte[] {42}, result.get(5, TimeUnit.SECONDS));
            }
        } finally {
            peer.release.countDown();
            readers.shutdownNow();
        }
    }

    /** A real TCP peer serving just the frames needed by the pool checks. */
    private static final class PoolPeer implements java.io.Closeable {
        final ServerSocket listener = new ServerSocket(0, 50, java.net.InetAddress.getLoopbackAddress());
        final Set<Socket> sockets = ConcurrentHashMap.newKeySet();
        final AtomicInteger accepts = new AtomicInteger();
        final AtomicInteger discoveryCalls = new AtomicInteger();
        final AtomicInteger dataAccepts = new AtomicInteger();
        final AtomicInteger statAccepts = new AtomicInteger();
        volatile long discoveryValidityMs = 500;
        volatile int discoverySchema = Messages.CONTROL_SCHEMA_VERSION;
        final ExecutorService threads = Executors.newCachedThreadPool();
        volatile CountDownLatch arrived = new CountDownLatch(0);
        volatile CountDownLatch release = new CountDownLatch(0);
        volatile boolean malformedStat;
        volatile boolean rejectLoad;
        volatile boolean wrongLoadRequestId;
        volatile boolean slowLoadHeader;
        volatile int loadByteDelayMs;
        volatile int slowLoadAfter;
        volatile CountDownLatch discoveryArrived = new CountDownLatch(0);
        volatile CountDownLatch discoveryRelease = new CountDownLatch(0);
        volatile int workerState = 2;
        final AtomicInteger statCalls = new AtomicInteger();
        final List<String> credentialProperties = java.util.Collections.synchronizedList(new ArrayList<>());
        final List<Long> readSizes = java.util.Collections.synchronizedList(new ArrayList<>());
        final List<Integer> loadCounts = java.util.Collections.synchronizedList(new ArrayList<>());
        final List<List<String>> loadBuckets = java.util.Collections.synchronizedList(new ArrayList<>());
        final List<Messages.LoadBlock> loaded = java.util.Collections.synchronizedList(new ArrayList<>());

        PoolPeer() throws IOException {
            threads.submit(() -> {
                try {
                    while (!listener.isClosed()) {
                        Socket socket = listener.accept();
                        sockets.add(socket);
                        accepts.incrementAndGet();
                        threads.submit(() -> serve(socket));
                    }
                } catch (IOException expectedOnClose) {
                    // Closing the fixture stops accept().
                }
            });
        }

        String address() {
            return "localhost:" + listener.getLocalPort();
        }

        private void writeReplyPart(Socket socket, byte[] bytes, int delay) throws IOException, InterruptedException {
            if (delay == 0) {
                socket.getOutputStream().write(bytes);
            } else {
                for (byte value : bytes) {
                    Thread.sleep(delay);
                    socket.getOutputStream().write(value);
                    socket.getOutputStream().flush();
                }
            }
        }

        void serve(Socket socket) {
            try (socket) {
                DataInputStream in = new DataInputStream(socket.getInputStream());
                boolean counted = false;
                while (true) {
                    byte[] header = new byte[Frame.HEADER_LEN];
                    in.readFully(header);
                    Frame request = Frame.decode(header);
                    byte[] body = new byte[request.length()];
                    in.readFully(body);
                    String broker = null;
                    if ((header[2] & 255) > 1) {
                        int metadataLength = java.nio.ByteBuffer.wrap(body).getShort() & 65535;
                        int end = 2 + metadataLength;
                        for (int at = 2; at < end;) {
                            int key = body[at] & 255;
                            int length = java.nio.ByteBuffer.wrap(body).getShort(at + 1) & 65535;
                            if (key == 6) broker = new String(body, at + 3, length, StandardCharsets.UTF_8);
                            at += 3 + length;
                        }
                        body = Arrays.copyOfRange(body, end, body.length);
                    }
                    int controlTag = request.type() == Frame.MsgType.CONTROL ? Messages.decodeBody(body).tag : -1;
                    if (controlTag != Messages.TAG_MEMBERSHIP_QUERY) {
                        credentialProperties.add(broker == null ? "STATIC" : broker);
                    }
                    byte[] response;
                    int byteDelay = 0;
                    if (request.type() == Frame.MsgType.GET_VERSIONED_RANGE) {
                        if (!counted) { dataAccepts.incrementAndGet(); counted = true; }
                        Bincode.Reader range = new Bincode.Reader(body);
                        range.variant(); range.string(); range.string();
                        range.u64(); range.u64(); range.string();
                        readSizes.add(range.u64());
                        arrived.countDown();
                        if (!release.await(5, TimeUnit.SECONDS)) {
                            throw new IOException("test response gate timed out");
                        }
                        response = new byte[] {42};
                    } else if (Messages.decodeBody(body).tag == Messages.TAG_MEMBERSHIP_QUERY) {
                        discoveryCalls.incrementAndGet();
                        discoveryArrived.countDown();
                        if (!discoveryRelease.await(5, TimeUnit.SECONDS)) throw new IOException("discovery gate timed out");
                        Bincode.Writer discovery = new Bincode.Writer().u16(discoverySchema).variant(Messages.TAG_MEMBERSHIP_LIST)
                                .u64(1).u64(1).u64(discoveryValidityMs);
                        if (discoverySchema == Messages.CONTROL_SCHEMA_VERSION) discovery.u8(0).u8(0);
                        discovery.u64(1).string("worker").u8(0).u8(0).variant(workerState);
                        if (workerState == 2) discovery.string("test-instance").string(address());
                        response = discovery.toBytes();
                    } else if (Messages.decodeBody(body).tag == Messages.TAG_LOAD_BLOCK
                            || Messages.decodeBody(body).tag == Messages.TAG_BATCH_LOAD) {
                        Messages.Response message = Messages.decodeBody(body);
                        int count = message.tag == Messages.TAG_BATCH_LOAD ? message.body.seqLen() : 1;
                        loadCounts.add(message.tag == Messages.TAG_BATCH_LOAD ? count : 0);
                        if (loadCounts.size() > slowLoadAfter) byteDelay = loadByteDelayMs;
                        List<Integer> failures = new ArrayList<>();
                        List<String> buckets = new ArrayList<>();
                        for (int i = 0; i < count; i++) {
                            ObjectId object = new ObjectId(Messages.backendFrom(message.body.variant()), message.body.string(), message.body.string());
                            buckets.add(object.bucket());
                            BlockId block = new BlockId(object, message.body.u64(), (int) message.body.u32(), message.body.string());
                            loaded.add(new Messages.LoadBlock(block, message.body.u64()));
                            if (object.key().equals("bad")) failures.add(i);
                        }
                        loadBuckets.add(List.copyOf(buckets));
                        Bincode.Writer ack = new Bincode.Writer().u16(6).variant(Messages.TAG_ACK).u8(rejectLoad ? 0 : 1).u8(rejectLoad ? 1 : 0);
                        if (rejectLoad) ack.string("origin unavailable");
                        if (message.tag == Messages.TAG_BATCH_LOAD && !rejectLoad) {
                            ack = new Bincode.Writer().u16(6).variant(Messages.TAG_BATCH_LOAD_RESULT).u64(failures.size());
                            for (int index : failures) ack.u32(index).string("origin failure");
                        }
                        response = ack.toBytes();
                    } else if (controlTag == Messages.TAG_LIST_OBJECTS) {
                        response = new Bincode.Writer().u16(Messages.CONTROL_SCHEMA_VERSION)
                                .variant(Messages.TAG_OBJECT_LIST).u64(0).toBytes();
                    } else {
                        if (!counted) { statAccepts.incrementAndGet(); counted = true; }
                        statCalls.incrementAndGet();
                        Bincode.Writer w = new Bincode.Writer().u16(Messages.CONTROL_SCHEMA_VERSION).variant(Messages.TAG_OBJECT_STAT);
                        if (!malformedStat) {
                            w.u64(1).string("v1");
                        }
                        response = w.toBytes();
                    }
                    byte[] replyHeader = new Frame(request.type(), 0,
                            request.requestId() + (wrongLoadRequestId && (controlTag == Messages.TAG_LOAD_BLOCK
                                    || controlTag == Messages.TAG_BATCH_LOAD) ? 1 : 0), response.length).encode();
                    replyHeader[2] = header[2];
                    writeReplyPart(socket, replyHeader, slowLoadHeader ? byteDelay : 0);
                    writeReplyPart(socket, response, slowLoadHeader ? 0 : byteDelay);
                    socket.getOutputStream().flush();
                }
            } catch (IOException expectedOnClose) {
                // EOF/reset is expected when the client discards or closes a connection.
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            } finally {
                sockets.remove(socket);
            }
        }

        @Override
        public void close() throws IOException {
            listener.close();
            for (Socket socket : sockets) {
                socket.close();
            }
            threads.shutdownNow();
        }
    }

    private static Messages.Response body(byte[] framed) {
        Frame header = Frame.decode(framed);
        byte[] payload = Arrays.copyOfRange(framed, Frame.HEADER_LEN, framed.length);
        assertEquals(header.length(), payload.length, "declared vs actual payload length");
        return Messages.decodeBody(payload);
    }

    private interface Check {
        void run() throws Exception;
    }

    private static void check(String name, Check c) {
        try {
            c.run();
            passed++;
            System.out.println("  ok   " + name);
        } catch (Throwable t) {
            failures.add(name + ": " + t.getMessage());
            System.out.println("  FAIL " + name + ": " + t.getMessage());
        }
    }

    private static void assertEquals(Object expected, Object actual, String what) {
        if (!expected.equals(actual)) {
            throw new AssertionError(what + " expected " + expected + " but was " + actual);
        }
    }

    private static void assertTrue(boolean condition, String what) {
        if (!condition) {
            throw new AssertionError(what);
        }
    }

    private static void assertBytes(byte[] expected, byte[] actual) {
        if (!Arrays.equals(expected, actual)) {
            throw new AssertionError(
                    "bytes differ\n      expected: " + hex(expected) + "\n      actual:   " + hex(actual));
        }
    }

    private static String hex(byte[] b) {
        StringBuilder sb = new StringBuilder(b.length * 2);
        for (byte x : b) {
            sb.append(String.format("%02x", x));
        }
        return sb.toString();
    }

    private static Path locateVectors(String[] args) {
        if (args.length > 0) {
            return Paths.get(args[0]);
        }
        // clients/java -> repository root
        return Paths.get("crates", "talon-transport", "tests", "conformance_vectors.json");
    }

    /**
     * Minimal reader for the vector file's fixed shape, so the client jar needs
     * no JSON dependency for its tests.
     */
    private static Map<String, byte[]> parseVectors(String json) throws IOException {
        Map<String, byte[]> out = new LinkedHashMap<>();
        int i = 0;
        while ((i = json.indexOf("\"name\":", i)) >= 0) {
            String name = quoted(json, json.indexOf('"', i + 7));
            int hexAt = json.indexOf("\"hex\":", i);
            if (hexAt < 0) {
                throw new IOException("vector " + name + " has no hex field");
            }
            String hex = quoted(json, json.indexOf('"', hexAt + 6));
            out.put(name, unhex(hex));
            i = hexAt;
        }
        if (out.isEmpty()) {
            throw new IOException("no vectors parsed; is the file the expected shape?");
        }
        return out;
    }

    private static String quoted(String s, int openQuote) {
        int end = s.indexOf('"', openQuote + 1);
        String raw = s.substring(openQuote + 1, end);
        // The generator emits plain ASCII names and hex, so no unescaping is
        // required beyond this.
        return raw;
    }

    private static byte[] unhex(String hex) {
        byte[] out = new byte[hex.length() / 2];
        for (int i = 0; i < out.length; i++) {
            out[i] = (byte) Integer.parseInt(hex.substring(i * 2, i * 2 + 2), 16);
        }
        return out;
    }
}
