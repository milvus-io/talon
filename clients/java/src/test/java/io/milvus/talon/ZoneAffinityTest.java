package io.milvus.talon;

import java.io.*;
import java.net.*;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;

/** Read and LOAD routing across explicit settings and Coordinator refreshes. */
public final class ZoneAffinityTest {
    public static void main(String[] args) throws Exception {
        ZoneOptions defaults = ZoneOptions.fromEnvironment(k -> null);
        if (defaults.affinity()) throw new AssertionError("unexpected default affinity");
        try { ZoneOptions.fromEnvironment(k -> "typo"); throw new AssertionError("invalid boolean accepted"); }
        catch (IllegalArgumentException expected) { }
        for (int state : new int[] {0, 1, 2}) {
            try (Cluster cluster = new Cluster(state, null);
                 TalonClient client = cluster.client("a")) {
                if (state == 2) assertBytes(client, 1);
                else expectUnavailable(client);
                if (cluster.remoteHits.get() != 0) throw new AssertionError("remote READ");
                if (state != 2) {
                    try { client.load("s3://bucket/key", "v", 8, RequestOptions.INHERIT); throw new AssertionError("LOAD remapped"); }
                    catch (IOException expected) { }
                    if (cluster.remoteHits.get() != 0) throw new AssertionError("remote LOAD");
                }
            }
        }
        for (String zone : new String[] {null, "absent"}) {
            try (Cluster cluster = new Cluster(2, null)) {
                cluster.routing.set(new Routing(true, "a"));
                try (TalonClient client = cluster.client(zone)) {
                    expectUnavailable(client);
                    if (cluster.localHits.get() + cluster.remoteHits.get() != 0) throw new AssertionError("unknown zone dialed");
                }
            }
        }
        for (TalonException.Code code : TalonException.Code.values()) {
            try (Cluster cluster = new Cluster(2, code); TalonClient client = cluster.client("a")) {
                try { read(client); throw new AssertionError("local error hidden"); }
                catch (TalonException expected) { if (expected.code() != code) throw expected; }
                if (cluster.remoteHits.get() != 0) throw new AssertionError("local failure retried remotely");
            }
        }
        try (Cluster cluster = new Cluster(0, null); TalonClient client = cluster.client("a")) {
            expectUnavailable(client);
            cluster.localState.set(2);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (true) {
                try { assertBytes(client, 1); break; }
                catch (TalonException unavailable) {
                    if (unavailable.code() != TalonException.Code.UNAVAILABLE) throw unavailable;
                    if (System.nanoTime() > deadline) throw new AssertionError("local recovery failed");
                    Thread.sleep(25);
                }
            }
            if (cluster.remoteHits.get() != 0) throw new AssertionError("recovery escaped local zone");
        }
        coordinatorPolicyRefresh();
        placementReuse();
        scalingDuringLoads();
        System.out.println("zone affinity: same-topology hints, in-flight LOAD, fail-closed routing and overrides passed");
    }

    private static void placementReuse() {
        Placement.Table table = Placement.Table.forWorkerIds(List.of("a", "b"), null);
        if (Placement.Table.forWorkerIds(List.of("b", "a", "b"), table) != table) {
            throw new AssertionError("reordered or repeated worker IDs changed placement");
        }
        if (Placement.Table.forWorkerIds(List.of("a", "c"), table) == table) {
            throw new AssertionError("worker replacement retained placement");
        }
    }

    private static void scalingDuringLoads() throws Exception {
        try (Cluster cluster = new Cluster(2, null)) {
            cluster.topology = new Topology(0, false);
            try (TalonClient client = cluster.client("a")) {
                LoadRequest request = new LoadRequest("s3://bucket/key", "v", 8);
                for (Topology next : List.of(new Topology(8, false), new Topology(9, false), new Topology(9, true))) {
                    LoadGate gate = new LoadGate(new CountDownLatch(2), new CountDownLatch(1));
                    cluster.loadGate = gate;
                    var single = cluster.tasks.submit(() -> client.load(request, RequestOptions.INHERIT));
                    var batch = cluster.tasks.submit(() -> client.batchLoad(List.of(request), RequestOptions.INHERIT));
                    try {
                        if (!gate.received().await(5, TimeUnit.SECONDS)) throw new AssertionError("loads did not reach Worker");
                        cluster.topology = next;
                        cluster.awaitRefresh();
                    } finally {
                        gate.acknowledge().countDown();
                    }
                    if (next.extraLocal()) {
                        expectMembershipChange(single, false);
                        expectMembershipChange(batch, true);
                    } else {
                        LoadResult expected = new LoadResult(8, 1);
                        if (!expected.equals(single.get(5, TimeUnit.SECONDS))
                                || !List.of(expected).equals(batch.get(5, TimeUnit.SECONDS))) {
                            throw new AssertionError("remote scaling changed load results");
                        }
                    }
                }
                if (cluster.remoteHits.get() != 0) throw new AssertionError("LOAD escaped local zone");
            }
        }
    }

    private static void expectMembershipChange(Future<?> result, boolean batch) throws Exception {
        try {
            result.get(5, TimeUnit.SECONDS);
            throw new AssertionError("local scaling did not invalidate load");
        } catch (ExecutionException failure) {
            Throwable cause = failure.getCause();
            if (batch && cause instanceof BatchLoadException incomplete) cause = incomplete.getCause();
            if (!(cause instanceof TalonException error) || error.code() != TalonException.Code.UNAVAILABLE
                    || !error.getMessage().contains("membership changed during load")) throw failure;
        }
    }

    private static void coordinatorPolicyRefresh() throws Exception {
        try (Cluster cluster = new Cluster(2, null)) {
            cluster.routing.set(new Routing(true, "a"));
            String coordinator = Cluster.address(cluster.coordinator);
            try (TalonClient client = TalonClient.connectWithZonePolicy(coordinator, 64, 8,
                    ZoneOptions.Policy.fromEnvironment(key -> null))) {
                assertBytes(client, 1);
                cluster.setRouting(new Routing(true, "b"));
                assertBytes(client, 2);
                int remoteBefore = cluster.remoteHits.get();
                LoadRequest request = new LoadRequest("s3://bucket/key", "v", 8);
                client.load(request, RequestOptions.INHERIT);
                client.batchLoad(List.of(request), RequestOptions.INHERIT);
                if (cluster.remoteHits.get() != remoteBefore + 2) throw new AssertionError("LOAD retained old zone");
                cluster.setRouting(new Routing(true, null));
                expectUnavailable(client);
                try { client.load(request, RequestOptions.INHERIT); throw new AssertionError("LOAD escaped zone"); }
                catch (TalonException expected) { if (expected.code() != TalonException.Code.UNAVAILABLE) throw expected; }
                try { client.batchLoad(List.of(request), RequestOptions.INHERIT); throw new AssertionError("BatchLoad escaped zone"); }
                catch (BatchLoadException expected) { }

                cluster.setRouting(new Routing(false, "a"));
                LoadGate gate = new LoadGate(new CountDownLatch(1), new CountDownLatch(1));
                cluster.loadGate = gate;
                var result = cluster.tasks.submit(() -> client.load(request, RequestOptions.INHERIT));
                try {
                    if (!gate.received().await(5, TimeUnit.SECONDS)) throw new AssertionError("LOAD did not reach Worker");
                    cluster.setRouting(new Routing(false, "b"));
                } finally {
                    gate.acknowledge().countDown();
                }
                if (!new LoadResult(8, 1).equals(result.get(5, TimeUnit.SECONDS))) {
                    throw new AssertionError("hint-only refresh changed in-flight LOAD result");
                }
            }
            cluster.routing.set(new Routing(true, "absent"));
            try (TalonClient client = TalonClient.connect(coordinator, 64, 8, new ZoneOptions(null, false))) {
                if (read(client).length != 8) throw new AssertionError("explicit false did not override affinity");
            }
            try (TalonClient client = cluster.client("a")) {
                assertBytes(client, 1);
            }
        }
    }

    static byte[] read(TalonClient client) throws IOException {
        return client.read("s3://bucket/key", "v", 8, 0, 8, RequestOptions.INHERIT);
    }
    static void assertBytes(TalonClient client, int value) throws IOException {
        byte[] expected = new byte[8]; Arrays.fill(expected, (byte) value);
        if (!Arrays.equals(read(client), expected)) throw new AssertionError("wrong zone bytes");
    }
    static void expectUnavailable(TalonClient client) throws IOException {
        try { read(client); throw new AssertionError("unavailable zone succeeded"); }
        catch (TalonException expected) { if (expected.code() != TalonException.Code.UNAVAILABLE) throw expected; }
    }

    record Routing(boolean affinity, String zone) {}
    record Topology(int remoteCount, boolean extraLocal) {}
    record LoadGate(CountDownLatch received, CountDownLatch acknowledge) {}

    static final class Cluster implements AutoCloseable {
        final ServerSocket coordinator = new ServerSocket(0);
        final ServerSocket local = new ServerSocket(0);
        final ServerSocket remote = new ServerSocket(0);
        final ExecutorService tasks = Executors.newCachedThreadPool();
        final AtomicInteger localState;
        final AtomicInteger localHits = new AtomicInteger();
        final AtomicInteger remoteHits = new AtomicInteger();
        final AtomicInteger discoveryRequests = new AtomicInteger();
        final AtomicReference<Routing> routing = new AtomicReference<>(new Routing(false, null));
        final TalonException.Code localError;
        volatile Topology topology = new Topology(1, false);
        volatile LoadGate loadGate;
        Cluster(int state, TalonException.Code error) throws IOException {
            localState = new AtomicInteger(state); localError = error;
            serve(coordinator, 0); serve(local, 1); serve(remote, 2);
        }
        TalonClient client(String zone) {
            return TalonClient.connect(address(coordinator), 64, 8, new ZoneOptions(zone, true));
        }
        void setRouting(Routing policy) throws InterruptedException {
            routing.set(policy);
            awaitRefresh();
        }
        void awaitRefresh() throws InterruptedException {
            // A subsequent query starts only after the preceding reply has been installed.
            int target = discoveryRequests.get() + 2;
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            while (discoveryRequests.get() < target) {
                if (System.nanoTime() >= deadline) throw new AssertionError("discovery refresh did not complete");
                Thread.sleep(10);
            }
        }
        static String address(ServerSocket server) { return "127.0.0.1:" + server.getLocalPort(); }
        void serve(ServerSocket server, int kind) {
            tasks.submit(() -> {
                try {
                    while (!server.isClosed()) {
                        Socket socket = server.accept();
                        socket.setSoTimeout(1000);
                        tasks.submit(() -> respond(socket, kind));
                    }
                } catch (IOException ignored) { }
            });
        }
        void respond(Socket socket, int kind) {
            try (socket) {
                DataInputStream in = new DataInputStream(socket.getInputStream());
                while (true) {
                    byte[] header = in.readNBytes(Frame.HEADER_LEN);
                    if (header.length == 0) return;
                    Frame request = Frame.decode(header);
                    byte[] body = in.readNBytes(request.length());
                    byte[] response;
                    int flags = 0;
                    if (kind == 0) {
                        Messages.Response control = Messages.decodeBody(body);
                        if (control.tag != Messages.TAG_MEMBERSHIP_QUERY || control.schema != 7) {
                            throw new AssertionError("expected schema 7 MembershipQuery");
                        }
                        discoveryRequests.incrementAndGet();
                        Routing policy = routing.get();
                        Topology members = topology;
                        int count = 1 + members.remoteCount() + (members.extraLocal() ? 1 : 0);
                        Bincode.Writer b = new Bincode.Writer().u16(7).variant(Messages.TAG_MEMBERSHIP_LIST)
                                .u64(count).u64(2).u64(100).u8(policy.affinity() ? 1 : 0).u8(policy.zone() == null ? 0 : 1);
                        if (policy.zone() != null) b.string(policy.zone());
                        b.u64(count);
                        int state = localState.get();
                        b.string("local").u8(1).string("a").u8(0).variant(state);
                        if (state == 2) b.string("local-instance").string(address(local));
                        if (members.extraLocal()) b.string("local-2").u8(1).string("a").u8(0).variant(0);
                        for (int i = 0; i < members.remoteCount(); i++) {
                            b.string("remote-" + i).u8(1).string("b").u8(0).variant(2)
                                    .string("remote-instance-" + i).string(address(remote));
                        }
                        response = b.toBytes();
                    } else {
                        (kind == 1 ? localHits : remoteHits).incrementAndGet();
                        if (request.type() == Frame.MsgType.CONTROL) {
                            Messages.Response control = Messages.decodeBody(body);
                            if (control.schema != 6) throw new AssertionError("expected schema 6 LOAD");
                            LoadGate gate = loadGate;
                            if (gate != null) {
                                gate.received().countDown();
                                if (!gate.acknowledge().await(5, TimeUnit.SECONDS)) return;
                            }
                            Bincode.Writer b = new Bincode.Writer().u16(6);
                            switch (control.tag) {
                                case Messages.TAG_LOAD_BLOCK -> b.variant(Messages.TAG_ACK).u8(1).u8(0);
                                case Messages.TAG_BATCH_LOAD -> b.variant(Messages.TAG_BATCH_LOAD_RESULT).u64(0);
                                default -> throw new AssertionError("unexpected control request");
                            }
                            response = b.toBytes();
                        } else if (kind == 1 && localError != null) {
                            ByteArrayOutputStream error = new ByteArrayOutputStream();
                            error.write(new byte[] {'T', 'L', 'E', '1'});
                            error.write(new Bincode.Writer().variant(localError.ordinal()).string("local failure").toBytes());
                            response = error.toByteArray();
                            flags = Frame.FLAG_ERROR;
                        } else { response = new byte[8]; Arrays.fill(response, (byte) kind); }
                    }
                    socket.getOutputStream().write(new Frame(request.type() == Frame.MsgType.CONTROL ? Frame.MsgType.CONTROL : Frame.MsgType.GET_RANGE,
                            flags, request.requestId(), response.length).encode());
                    socket.getOutputStream().write(response);
                }
            } catch (IOException ignored) { }
            catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); }
        }
        public void close() throws IOException {
            coordinator.close(); local.close(); remote.close(); tasks.shutdownNow();
        }
    }
}
