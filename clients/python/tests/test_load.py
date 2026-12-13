"""Offline binding tests using real TCP frames; also embedded in Rust tests."""
import io
import json
import concurrent.futures
import socketserver
import struct
import threading
import unittest

import talon

def string(value):
    value = value.encode()
    return struct.pack("<Q", len(value)) + value


class Peer(socketserver.ThreadingTCPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, *, zone_affinity=False):
        super().__init__(("127.0.0.1", 0), Handler)
        self.frames = []
        self.namespaces = []
        self.brokers = []
        self.errors = []
        self.reject = False
        self.drop_reply = False
        self.zone_affinity = zone_affinity
        self.thread = threading.Thread(target=self.serve_forever, daemon=True)
        self.thread.start()

    @property
    def address(self):
        return "%s:%s" % self.server_address

    def __exit__(self, *args):
        self.shutdown()
        self.server_close()
        self.thread.join(timeout=5)


class Handler(socketserver.StreamRequestHandler):
    def handle(self):
        self.request.settimeout(5)
        try:
            while True:
                header = self.rfile.read(16)
                if not header:
                    return
                magic, version, kind, flags, reserved, request_id, length = struct.unpack(">HBBHHII", header)
                assert magic == 0x544C and version in (1, 3, 4) and kind in (0, 10, 11)
                body = io.BytesIO(self.rfile.read(length))
                namespace = "default"
                broker = None
                fields = {}
                if version >= 3:
                    metadata_size = struct.unpack(">H", body.read(2))[0]
                    metadata = io.BytesIO(body.read(metadata_size))
                    while metadata.tell() < metadata_size:
                        key, size = struct.unpack(">BH", metadata.read(3))
                        fields[key] = metadata.read(size)
                    assert version != 3 or 5 in fields
                    namespace = fields.get(5, b"default").decode()
                    if version == 4:
                        broker = json.loads(fields[6])
                def read_string():
                    size = struct.unpack("<Q", body.read(8))[0]
                    return body.read(size).decode()
                if kind in (10, 11):
                    if kind == 11:
                        assert struct.unpack("<I", body.read(4))[0] == 0
                        scoped_namespace = read_string()
                        # v4 requires broker metadata; its namespace may live
                        # solely in the scoped data-plane message body.
                        if 5 in fields:
                            assert scoped_namespace == namespace
                        namespace = scoped_namespace
                    self.server.brokers.append(("read", namespace, broker))
                    assert struct.unpack("<I", body.read(4))[0] == 0
                    assert (read_string(), read_string()) == ("bucket", "file")
                    offset, count = struct.unpack("<QQ", body.read(16))
                    assert offset == 0
                    assert read_string() == "v1"
                    assert struct.unpack("<Q", body.read(8))[0] == 3
                    assert not body.read()
                    reply = {"team-a": b"A", "team-b": b"B", "default": b"D"}[namespace] * count
                    self.wfile.write(struct.pack(">HBBHHII", 0x544C, 1, 2, 0, 0, request_id, len(reply)) + reply)
                    self.wfile.flush()
                    continue
                schema, tag = struct.unpack("<HI", body.read(6))
                assert schema == (6 if tag in (19, 20) else 7)
                if tag != 4:
                    self.server.brokers.append((tag, namespace, broker))
                if tag == 4:
                    reply = struct.pack("<HIQQQ??Q", schema, 5, 1, 1, 500,
                                        self.server.zone_affinity, False, 1)
                    reply += string("worker") + b"\0\0" + struct.pack("<I", 2)
                    reply += string("instance") + string(self.server.address)
                elif tag == 8:
                    assert struct.unpack("<I", body.read(4))[0] == 0
                    assert (read_string(), read_string()) == ("bucket", "file")
                    reply = struct.pack("<HIQ", schema, 9, 3) + string(namespace)
                elif tag == 10:
                    assert read_string() == "s3/bucket"
                    reply = struct.pack("<HIQ", schema, 11, 1) + string(namespace) + struct.pack("<Q", 3)
                else:
                    assert tag in (19, 20), "unexpected metadata or non-load request"
                    count = struct.unpack("<Q", body.read(8))[0] if tag == 20 else 1
                    entries = []
                    for _ in range(count):
                        backend = struct.unpack("<I", body.read(4))[0]
                        bucket, key = read_string(), read_string()
                        offset, block_size = struct.unpack("<QI", body.read(12))
                        source_version = read_string()
                        size = struct.unpack("<Q", body.read(8))[0]
                        entries.append((backend, bucket, key, offset, block_size, source_version, size))
                    assert not body.read()
                    self.server.frames.append((tag, entries))
                    self.server.namespaces.append(namespace)
                    if self.server.drop_reply:
                        return
                    if tag == 20 and not self.server.reject:
                        failures = [(i, e) for i, e in enumerate(entries) if e[2] == "bad"]
                        reply = struct.pack("<HIQ", schema, 21, len(failures))
                        for i, _ in failures:
                            reply += struct.pack("<I", i) + string("origin failure")
                    else:
                        reply = struct.pack("<HI", schema, 6)
                        reply += b"\0\1" + string("origin unavailable") if self.server.reject else b"\1\0"
                self.wfile.write(struct.pack(">HBBHHII", 0x544C, 1, 0, 0, 0, request_id, len(reply)) + reply)
                self.wfile.flush()
        except Exception as error:
            self.server.errors.append(error)


class LoadTests(unittest.TestCase):
    def test_inherits_coordinator_affinity(self):
        uri = "s3://bucket/file"
        with Peer(zone_affinity=True) as peer:
            client = talon.Client(peer.address, block_size=8)
            with self.assertRaises(talon.UnavailableError):
                client.load(uri, version="v1", size=3)
            self.assertFalse(peer.brokers)
            self.assertFalse(peer.errors)

    def test_namespace_and_broker_are_sent_together_for_every_operation(self):
        broker = {"url": "http://localhost/broker", "request": {
            "csp": "aws", "region": "us-west-2", "bucket": "bucket", "roleArn": "fixture"},
            "origin": {"endpoint": "storage.example", "region": "us-west-2"}}
        options = {"namespace": "team-a", "request_options": {
            "credential_broker": json.dumps(broker)}}
        with Peer() as peer:
            client = talon.Client(peer.address, block_size=8)
            self.assertEqual(client.stat("s3://bucket/file", **options).version, "team-a")
            self.assertEqual([entry.path for entry in client.list("s3/bucket", **options)], ["team-a"])
            self.assertEqual(client.read("s3://bucket/file", version="v1", size=3, length=3,
                                         **options), b"AAA")
            self.assertEqual(client.load("s3://bucket/file", version="v1", size=3,
                                         **options).blocks, 1)
            self.assertEqual(client.batch_load([talon.LoadRequest("s3://bucket/file", "v1", 3)],
                                               **options)[0].blocks, 1)
            self.assertEqual([operation for operation, _, _ in peer.brokers], [8, 10, "read", 19, 20])
            self.assertTrue(all(namespace == "team-a" and observed == broker
                                for _, namespace, observed in peer.brokers))
            self.assertEqual(client.stat("s3://bucket/file").version, "default")
            self.assertEqual(peer.brokers[-1], (8, "default", None))
            self.assertFalse(peer.errors)
            del client

    def test_combined_options_are_validated_before_empty_operations(self):
        client = talon.Client("127.0.0.1:1", block_size=8)
        valid_broker = json.dumps({"url": "http://localhost/broker", "request": {},
                                  "origin": {"endpoint": "storage.example"}})
        invalid_brokers = ["PRIVATE_FIXTURE_MARKER", json.dumps({
            "url": "http://localhost/broker/PRIVATE_FIXTURE_MARKER", "request": {}})]
        for origin in (None, {}, {"request_timeout_ms": 17}, {"endpoint": None},
                       {"endpoint": ""}, {"endpoint": " \t\n"}):
            invalid_brokers.append(json.dumps({
                "url": "http://localhost/broker/PRIVATE_FIXTURE_MARKER", "request": {},
                "origin": origin}))
        for csp in ("aws", "ali", "tc", "hwc"):
            for origin in ({"endpoint": "storage.example"},
                           {"endpoint": "storage.example", "region": None},
                           {"endpoint": "storage.example", "region": ""},
                           {"endpoint": "storage.example", "region": " \t\n"}):
                invalid_brokers.append(json.dumps({
                    "url": "http://localhost/broker/PRIVATE_FIXTURE_MARKER",
                    "request": {"csp": csp, "region": "broker-region"}, "origin": origin}))
        for namespace, broker in [("", valid_broker)] + [
                ("team-a", broker) for broker in invalid_brokers]:
            options = {"namespace": namespace, "request_options": {"credential_broker": broker}}
            for operation in (
                lambda: client.read("s3://bucket/file", length=0, **options),
                lambda: client.stat("s3://bucket/file", **options),
                lambda: client.list("s3/bucket", **options),
                lambda: client.load("s3://bucket/file", version="v1", size=0, **options),
                lambda: client.batch_load([], **options),
            ):
                with self.assertRaises(ValueError) as caught:
                    operation()
                self.assertNotIn("PRIVATE_FIXTURE_MARKER", str(caught.exception))

    def test_same_client_routes_read_stat_and_list_per_request(self):
        with Peer() as peer:
            client = talon.Client(peer.address, block_size=8)
            def request(namespace):
                expected = namespace or "default"
                self.assertEqual(client.stat("s3://bucket/file", namespace=namespace).version, expected)
                self.assertEqual([entry.path for entry in client.list("s3/bucket", namespace=namespace)], [expected])
                self.assertEqual(client.read("s3://bucket/file", version="v1", size=3, length=3,
                                             namespace=namespace),
                                 {"team-a": b"AAA", "team-b": b"BBB", "default": b"DDD"}[expected])
            with concurrent.futures.ThreadPoolExecutor(max_workers=3) as executor:
                list(executor.map(request, ["team-a", "team-b", None]))
            self.assertEqual(client.stat("s3://bucket/file").version, "default")
            self.assertFalse(peer.errors)
            del client

    def test_named_namespace_is_sent_for_single_and_batch_loads(self):
        with Peer() as peer:
            client = talon.Client(peer.address, block_size=8)
            def load(namespace):
                result = client.load("s3://bucket/file", version="v1", size=3,
                                     namespace=namespace)
                self.assertEqual((result.size, result.blocks), (3, 1))
                results = client.batch_load([talon.LoadRequest("s3://bucket/file", "v1", 3)],
                                            namespace=namespace)
                self.assertEqual([(r.size, r.blocks) for r in results], [(3, 1)])
            with concurrent.futures.ThreadPoolExecutor(max_workers=3) as executor:
                list(executor.map(load, ["team-a", "team-b", None]))
            client.load("s3://bucket/file", version="v1", size=3)
            self.assertEqual(sorted(peer.namespaces),
                             ["default"] * 3 + ["team-a"] * 2 + ["team-b"] * 2)
            self.assertFalse(peer.errors)
            del client

    def test_invalid_namespaces_are_rejected_by_every_operation(self):
        client = talon.Client("127.0.0.1:1", block_size=8)
        for namespace in (None, "default", "team-a.b_1", "x" * 255):
            self.assertEqual(client.read("s3://bucket/file", version="v1", size=0, length=0, namespace=namespace), b"")
            self.assertEqual(client.load("s3://bucket/file", version="v1", size=0, namespace=namespace).blocks, 0)
            self.assertEqual(client.batch_load([], namespace=namespace), [])
        for namespace in ("", ".", "..", "a/b", "a b", "租户", "worker_identity", ".worker.lock", "x" * 256):
            with self.subTest(namespace=namespace):
                with self.assertRaises(ValueError):
                    client.read("s3://bucket/file", length=0, version="v1", size=0, namespace=namespace)
                with self.assertRaises(ValueError):
                    client.stat("s3://bucket/file", namespace=namespace)
                with self.assertRaises(ValueError):
                    client.list("s3/bucket", namespace=namespace)
                with self.assertRaises(ValueError):
                    client.load("s3://bucket/file", version="v1", size=0, namespace=namespace)
                with self.assertRaises(ValueError):
                    client.batch_load([], namespace=namespace)

    def test_single_and_batch_use_the_expected_frames(self):
        with Peer() as peer:
            client = talon.Client(peer.address, block_size=8)
            result = client.load("s3://bucket/file", version="v1", size=9)
            self.assertEqual((result.size, result.blocks), (9, 2))
            requests = [talon.LoadRequest("s3://bucket/file-%d" % i, "v2", 3) for i in range(1025)]
            requests.append(talon.LoadRequest("s3://bucket/empty", "v2", 0))
            results = client.batch_load(requests)
            self.assertEqual([(r.size, r.blocks) for r in results], [(3, 1)] * 1025 + [(0, 0)])
            singles = sorted(entry for tag, entries in peer.frames if tag == 19 for entry in entries)
            self.assertEqual(singles, [(0, "bucket", "file", 0, 8, "v1", 8), (0, "bucket", "file", 8, 8, "v1", 1)])
            self.assertEqual(sorted(len(entries) for tag, entries in peer.frames if tag == 20), [1, 1024])
            self.assertTrue(all(e[5:] == ("v2", 3) for tag, entries in peer.frames if tag == 20 for e in entries))
            self.assertEqual(peer.namespaces, ["default"] * len(peer.frames))
            self.assertFalse(peer.errors)
            del client

    def test_partial_failure_list_and_lost_reply(self):
        with Peer() as peer:
            client = talon.Client(peer.address, block_size=8)
            with self.assertRaises(talon.BatchLoadError) as caught:
                client.batch_load([
                    talon.LoadRequest("s3://bucket/good", "v1", 8),
                    talon.LoadRequest("s3://bucket/bad", "v1", 1025 * 8),
                    talon.LoadRequest("s3://bucket/bad", "v1", 0),
                    talon.LoadRequest("s3://bucket/bad", "v1", 8),
                ])
            self.assertEqual([(f.index, f.uncertain, f.error) for f in caught.exception.failed_files],
                             [(1, False, "origin failure"), (3, False, "origin failure")])
            self.assertEqual(sum(len(entries) for _, entries in peer.frames), 1027)
            del client
        with Peer() as peer:
            peer.drop_reply = True
            client = talon.Client(peer.address, block_size=8)
            with self.assertRaises(talon.BatchLoadError) as caught:
                client.batch_load([talon.LoadRequest("s3://bucket/file", "v1", 8)])
            self.assertEqual([(f.index, f.uncertain) for f in caught.exception.failed_files], [(0, True)])
            del client

    def test_rejection_and_invalid_inputs(self):
        with Peer() as peer:
            peer.reject = True
            client = talon.Client(peer.address, block_size=8)
            with self.assertRaises(OSError):
                client.batch_load([talon.LoadRequest("s3://bucket/file", "v1", 3)])
            self.assertEqual(len(peer.frames), 1, "worker rejection must not be replayed")
            self.assertFalse(peer.errors)
            del client
        client = talon.Client("127.0.0.1:1", block_size=8)
        self.assertEqual(client.batch_load([]), [])
        self.assertEqual(client.load("s3://bucket/empty", version="v1", size=0).blocks, 0)
        with self.assertRaises(TypeError):
            client.load("s3://bucket/file", version="v1")
        with self.assertRaises(ValueError):
            talon.LoadRequest("s3://bucket/file", "", 1)
        with self.assertRaises(talon.UnavailableError):
            client.load("s3://bucket/file", version="v1", size=1)


def run_tests():
    return unittest.TextTestRunner().run(unittest.defaultTestLoader.loadTestsFromTestCase(LoadTests)).wasSuccessful()


if __name__ == "__main__":
    unittest.main()
