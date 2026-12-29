import hashlib
import csv
import json
import socket
import tempfile
import sys
import time
import threading
import unittest
import uuid
from pathlib import Path
from types import ModuleType
from unittest import mock

import call as voice_runner
import gui
import server as protocol
import video_call as video_runner
from server import (
    ChatServer,
    FileReceiver,
    PacketLossTracker,
    PerformanceTelemetry,
    build_media_command,
    send_file,
)


class ChatServerIntegrationTests(unittest.TestCase):
    def setUp(self):
        self.server = ChatServer(host="127.0.0.1", port=0)
        self.port = self.server.start_in_thread()
        self.sockets = []
        self.clients = {}

    def tearDown(self):
        for sock in self.sockets:
            try:
                sock.close()
            except OSError:
                pass
        self.server.close()

    def connect_user(self, username):
        sock = socket.create_connection(("127.0.0.1", self.port), timeout=3)
        sock.settimeout(3)
        self.sockets.append(sock)
        protocol.send_control(sock, {"type": "login", "username": username})
        welcome = self.recv_control(sock, "system")
        self.assertEqual(welcome["text"], "Welcome " + username + "!")
        self.clients[username] = sock
        return sock

    @staticmethod
    def recv_control(sock, expected_type, timeout=3):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            sock.settimeout(max(0.05, deadline - time.monotonic()))
            frame = protocol.recv_frame(sock)
            if frame.frame_type in (
                    protocol.CONTROL, protocol.ACTIVE_CLIENT_LIST,
                    protocol.GROUP_MESSAGE, protocol.PRIVATE_MESSAGE):
                message = protocol.decode_control(frame)
                if message.get("type") == expected_type:
                    return message
        raise AssertionError("Did not receive control message " + expected_type)

    def recv_users(self, sock, expected_names):
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            message = self.recv_control(sock, "users", deadline - time.monotonic())
            if set(message["list"]) == set(expected_names):
                return message
        raise AssertionError("Did not receive the expected active-user directory")

    def test_three_clients_rooms_private_messages_and_sync(self):
        alice = self.connect_user("alice")
        bob = self.connect_user("bob")
        carol = self.connect_user("carol")
        for sock in (alice, bob, carol):
            users = self.recv_users(sock, {"alice", "bob", "carol"})
            self.assertEqual(set(users["list"]), {"alice", "bob", "carol"})

        protocol.send_control(alice, {"type": "create", "name": "Study group"})
        created = self.recv_control(alice, "created")
        code = created["code"]
        protocol.send_control(bob, {"type": "join", "code": code})
        joined = self.recv_control(bob, "joined")
        self.assertEqual(joined["code"], code)
        self.recv_control(alice, "system")

        protocol.send_control(alice, {
            "type": "msg", "code": code, "text": "room only",
            "message_id": "group-message-1",
        })
        self.assertEqual(self.recv_control(alice, "msg")["text"], "room only")
        self.assertEqual(self.recv_control(bob, "msg")["text"], "room only")
        carol.settimeout(0.15)
        with self.assertRaises(socket.timeout):
            protocol.recv_frame(carol)

        protocol.send_control(carol, {
            "type": "msg", "code": code, "text": "unauthorized",
            "message_id": "not-a-member",
        })
        denial = self.recv_control(carol, "delivery_failed")
        self.assertIn("not in group", denial["text"])

        protocol.send_control(alice, {
            "type": "private", "to": "bob", "text": "secret",
            "message_id": "private-message-1",
        })
        private_message = self.recv_control(bob, "private")
        self.assertEqual(private_message["text"], "secret")
        self.assertEqual(private_message["from"], "alice")
        carol.settimeout(0.15)
        with self.assertRaises(socket.timeout):
            protocol.recv_frame(carol)

        protocol.send_control(alice, {
            "type": "private", "to": "offline-user", "text": "are you there?",
            "message_id": "offline-private",
        })
        failed = self.recv_control(alice, "delivery_failed")
        self.assertEqual(failed["message_id"], "offline-private")
        self.assertIn("not online", failed["text"])

        protocol.send_control(bob, {"type": "leave", "code": code})
        self.assertEqual(self.recv_control(bob, "left")["code"], code)
        self.recv_control(alice, "system")

        carol.close()
        self.sockets.remove(carol)
        deadline = time.monotonic() + 3
        while "carol" in self.server.clients and time.monotonic() < deadline:
            time.sleep(0.01)
        reconnected = self.connect_user("carol")
        users = self.recv_control(reconnected, "users")
        self.assertEqual(set(users["list"]), {"alice", "bob", "carol"})

    def test_binary_file_transfer_is_chunked_and_integrity_checked(self):
        sender = self.connect_user("sender")
        receiver = self.connect_user("receiver")
        self.recv_users(sender, {"sender", "receiver"})
        self.recv_users(receiver, {"sender", "receiver"})
        payload = bytes(range(251)) * 9000
        transfer_id = str(uuid.uuid4())
        metadata = {
            "transfer_id": transfer_id,
            "filename": "sample.bin",
            "size": len(payload),
            "to": "receiver",
        }
        protocol.send_frame(
            sender, protocol.FILE_METADATA, {}, json.dumps(metadata).encode("utf-8"),
        )
        receiver_metadata = protocol.recv_frame(receiver)
        self.assertEqual(receiver_metadata.frame_type, protocol.FILE_METADATA)
        received_metadata = json.loads(receiver_metadata.payload.decode("utf-8"))
        self.assertEqual(received_metadata["filename"], "sample.bin")

        chunk_size = protocol.MAX_FILE_CHUNK_BYTES
        for offset in range(0, len(payload), chunk_size):
            chunk = payload[offset:offset + chunk_size]
            protocol.send_frame(
                sender, protocol.FILE_CHUNK,
                {"transfer_id": transfer_id, "offset": offset}, chunk,
            )
        digest = hashlib.sha256(payload).hexdigest()
        protocol.send_frame(
            sender, protocol.FILE_COMPLETE, {},
            json.dumps({"transfer_id": transfer_id, "sha256": digest}).encode("utf-8"),
        )

        received = bytearray()
        while True:
            frame = protocol.recv_frame(receiver)
            if frame.frame_type == protocol.FILE_CHUNK:
                received.extend(frame.payload)
            elif frame.frame_type == protocol.FILE_COMPLETE:
                result = json.loads(frame.payload.decode("utf-8"))
                break
            else:
                self.fail("Unexpected frame during file transfer: " + frame.frame_type)
        self.assertEqual(bytes(received), payload)
        self.assertEqual(result["sha256"], digest)
        self.assertEqual(result["size"], len(payload))

    def test_file_size_limit_is_enforced(self):
        sender = self.connect_user("sender")
        receiver = self.connect_user("receiver")
        self.recv_users(sender, {"sender", "receiver"})
        self.recv_users(receiver, {"sender", "receiver"})
        metadata = {
            "transfer_id": "too-large",
            "filename": "large.bin",
            "size": self.server.max_file_bytes + 1,
            "to": "receiver",
        }
        protocol.send_frame(
            sender, protocol.FILE_METADATA, {}, json.dumps(metadata).encode("utf-8"),
        )
        error = self.recv_control(sender, "system")
        self.assertIn("size limit", error["text"])
        self.assertEqual(len(self.server.transfers), 0)

    def test_disconnect_aborts_incomplete_transfer_for_recipient(self):
        sender = self.connect_user("sender")
        receiver = self.connect_user("receiver")
        self.recv_users(sender, {"sender", "receiver"})
        self.recv_users(receiver, {"sender", "receiver"})
        transfer_id = "interrupted-transfer"
        metadata = {
            "transfer_id": transfer_id, "filename": "partial.bin",
            "size": 10, "to": "receiver",
        }
        protocol.send_frame(
            sender, protocol.FILE_METADATA, {}, json.dumps(metadata).encode("utf-8"),
        )
        self.assertEqual(protocol.recv_frame(receiver).frame_type, protocol.FILE_METADATA)
        protocol.send_frame(
            sender, protocol.FILE_CHUNK,
            {"transfer_id": transfer_id, "offset": 0}, b"part",
        )
        self.assertEqual(protocol.recv_frame(receiver).frame_type, protocol.FILE_CHUNK)

        sender.close()
        self.sockets.remove(sender)
        aborted = protocol.decode_control(protocol.recv_frame(receiver))
        self.assertEqual(aborted["type"], "transfer_failed")
        self.assertEqual(aborted["transfer_id"], transfer_id)
        self.assertEqual(len(self.server.transfers), 0)

    def test_disconnect_before_ack_reports_failed_private_delivery(self):
        alice = self.connect_user("alice")
        bob = self.connect_user("bob")
        self.recv_users(alice, {"alice", "bob"})
        self.recv_users(bob, {"alice", "bob"})
        message_id = "pending-private"
        protocol.send_control(alice, {
            "type": "private", "to": "bob", "text": "hello",
            "message_id": message_id,
        })
        deadline = time.monotonic() + 2
        while (("alice", message_id) not in self.server.pending_acks and
               time.monotonic() < deadline):
            time.sleep(0.01)
        bob.close()
        self.sockets.remove(bob)
        failed = self.recv_control(alice, "delivery_failed")
        self.assertEqual(failed["message_id"], message_id)
        self.assertIn("disconnected", failed["text"])

    def test_legacy_line_delimited_control_messages_remain_supported(self):
        sock = socket.create_connection(("127.0.0.1", self.port), timeout=3)
        sock.settimeout(3)
        self.sockets.append(sock)

        def send_legacy(message):
            sock.sendall((json.dumps(message) + "\n").encode("utf-8"))

        def recv_legacy(expected_type):
            deadline = time.monotonic() + 3
            while time.monotonic() < deadline:
                data = bytearray()
                while not data.endswith(b"\n"):
                    data.extend(sock.recv(1))
                message = json.loads(data.decode("utf-8"))
                if message.get("type") == expected_type:
                    return message
            raise AssertionError("Did not receive legacy " + expected_type)

        send_legacy({"type": "login", "username": "legacy"})
        self.assertIn("Welcome", recv_legacy("system")["text"])
        self.assertIn("legacy", recv_legacy("users")["list"])
        send_legacy({"type": "create", "name": "Legacy room"})
        self.assertEqual(recv_legacy("created")["name"], "Legacy room")

    def test_server_shutdown_closes_unregistered_connections(self):
        sock = socket.create_connection(("127.0.0.1", self.port), timeout=3)
        sock.settimeout(1)
        self.sockets.append(sock)
        deadline = time.monotonic() + 2
        while not self.server.connections and time.monotonic() < deadline:
            time.sleep(0.01)
        self.assertTrue(self.server.connections)
        self.server.close()
        self.assertEqual(sock.recv(1), b"")

    def test_voice_and_video_call_signaling_forward_peer_ports(self):
        alice = self.connect_user("alice")
        bob = self.connect_user("bob")
        self.recv_users(alice, {"alice", "bob"})
        self.recv_users(bob, {"alice", "bob"})

        protocol.send_control(alice, {
            "type": "call", "to": "bob", "port": 6001, "mode": "voice",
        })
        incoming = self.recv_control(bob, "incoming_call")
        self.assertEqual(incoming["from"], "alice")
        self.assertEqual(incoming["ip"], "127.0.0.1")
        self.assertEqual((incoming["port"], incoming["mode"]), (6001, "voice"))

        protocol.send_control(bob, {
            "type": "accept", "to": "alice", "port": 6002, "mode": "voice",
        })
        accepted = self.recv_control(alice, "call_accepted")
        self.assertEqual(accepted["from"], "bob")
        self.assertEqual(accepted["ip"], "127.0.0.1")
        self.assertEqual((accepted["port"], accepted["mode"]), (6002, "voice"))

        protocol.send_control(alice, {"type": "hangup", "to": "bob"})
        self.assertEqual(self.recv_control(bob, "call_ended")["from"], "alice")

        protocol.send_control(alice, {
            "type": "call", "to": "bob", "port": 7001, "mode": "video",
        })
        video_incoming = self.recv_control(bob, "incoming_call")
        self.assertEqual((video_incoming["port"], video_incoming["mode"]), (7001, "video"))
        protocol.send_control(bob, {
            "type": "accept", "to": "alice", "port": 7002, "mode": "video",
        })
        video_accepted = self.recv_control(alice, "call_accepted")
        self.assertEqual(
            (video_accepted["port"], video_accepted["mode"]), (7002, "video"),
        )
        protocol.send_control(alice, {"type": "hangup", "to": "bob"})
        self.assertEqual(self.recv_control(bob, "call_ended")["from"], "alice")

        protocol.send_control(alice, {
            "type": "call", "to": "bob", "port": 7001, "mode": "video",
        })
        self.recv_control(bob, "incoming_call")
        protocol.send_control(bob, {"type": "reject", "to": "alice"})
        self.assertEqual(self.recv_control(alice, "call_rejected")["from"], "bob")


class CallLifecycleTests(unittest.TestCase):
    def test_media_process_watcher_reports_ready_before_exit(self):
        app = gui.ChatApp.__new__(gui.ChatApp)
        app.incoming = mock.Mock()
        process = mock.Mock(pid=2468)
        process.stdout = ["MEDIA_READY\n"]
        process.wait.return_value = 0

        app._watch_call_process(process)

        self.assertEqual(
            [call.args[0]["type"] for call in app.incoming.put.call_args_list],
            ["_call_media_ready", "_call_process_exit"],
        )

    def test_incoming_call_is_accepted_only_after_media_ready(self):
        app = gui.ChatApp.__new__(gui.ChatApp)
        call = {
            "peer": "alice", "mode": "voice", "state": "incoming",
            "process": None, "outgoing": False, "accepted": False,
            "accept_pending": False, "ip": "127.0.0.1", "port": 6001,
        }
        app.active_call = call
        app.connection_status = mock.Mock()
        app.send_message = mock.Mock(return_value=True)
        app._render_call_window = mock.Mock()
        app._start_media = mock.Mock()

        app.accept_call()

        self.assertEqual(call["state"], "starting")
        self.assertTrue(call["accept_pending"])
        app.send_message.assert_not_called()
        app._start_media.assert_called_once_with(call, 6002, "127.0.0.1", 6001)

        call["process"] = mock.Mock(pid=1234)
        app._handle_event({"type": "_call_media_ready", "pid": 1234})

        app.send_message.assert_called_once_with({
            "type": "accept", "to": "alice", "port": 6002, "mode": "voice",
        })
        self.assertFalse(call["accept_pending"])
        self.assertTrue(call["accepted"])
        self.assertEqual(call["state"], "active")

    def test_incoming_media_start_failure_rejects_instead_of_accepting(self):
        app = gui.ChatApp.__new__(gui.ChatApp)
        process = mock.Mock(pid=4321)
        process.poll.return_value = 1
        call = {
            "peer": "alice", "mode": "video", "state": "starting",
            "process": process, "outgoing": False, "accepted": False,
            "accept_pending": True,
        }
        app.active_call = call
        app.root = mock.Mock()
        app.send_message = mock.Mock(return_value=True)
        app._render_call_window = mock.Mock()

        app._handle_event({
            "type": "_call_process_exit", "pid": 4321, "return_code": 1,
        })

        app.send_message.assert_called_once_with({"type": "reject", "to": "alice"})
        self.assertIsNone(app.active_call)

    def test_video_call_survives_one_way_media_and_transient_udp_reset(self):
        camera_recovered = threading.Event()

        class FakeCamera:
            def __init__(self):
                self.failed_reads = 0

            def isOpened(self):
                return True

            def read(self):
                if self.failed_reads < 25:
                    self.failed_reads += 1
                    return False, None
                camera_recovered.set()
                time.sleep(0.01)
                return True, b"frame"

            def release(self):
                pass

        class FakeEncodedFrame:
            def tobytes(self):
                return b"\xff\xd8frame\xff\xd9"

        class OneWaySocket:
            def __init__(self, *args):
                self.send_count = 0

            def bind(self, address):
                pass

            def settimeout(self, timeout):
                pass

            def sendto(self, packet, address):
                self.send_count += 1
                if self.send_count == 1:
                    raise ConnectionResetError(10054, "peer UDP port is not ready")
                return len(packet)

            def recvfrom(self, size):
                time.sleep(0.02)
                raise socket.timeout()

            def close(self):
                pass

        fake_socket = OneWaySocket()
        frame_receives = []
        cv2 = ModuleType("cv2")
        cv2.error = RuntimeError
        cv2.IMWRITE_JPEG_QUALITY = 1
        cv2.IMREAD_COLOR = 1
        cv2.VideoCapture = lambda device: FakeCamera()
        cv2.resize = lambda frame, size: frame
        cv2.imencode = lambda extension, frame, options: (True, FakeEncodedFrame())
        cv2.imdecode = lambda frame, mode: b"decoded-frame"
        cv2.imshow = lambda title, frame: frame_receives.append(frame)
        cv2.waitKey = lambda delay: -1
        cv2.destroyAllWindows = lambda: None
        numpy = ModuleType("numpy")
        numpy.uint8 = "uint8"
        numpy.frombuffer = lambda payload, dtype: payload
        failures = []

        def delayed_hangup():
            time.sleep(1.6)
            return "q"

        def run_video():
            try:
                video_runner.video_call(7002, "127.0.0.1", 7001)
            except Exception as exc:
                failures.append(exc)

        with tempfile.TemporaryDirectory() as temporary:
            with mock.patch.dict("sys.modules", {"cv2": cv2, "numpy": numpy}), \
                    mock.patch.object(video_runner.socket, "socket",
                                      return_value=fake_socket), \
                    mock.patch("builtins.input", side_effect=delayed_hangup), \
                    mock.patch.object(
                        video_runner, "TELEMETRY_CSV", Path(temporary) / "media.csv",
                    ):
                worker = threading.Thread(target=run_video)
                worker.start()
                time.sleep(0.15)
                self.assertTrue(
                    worker.is_alive(),
                    "temporary missing video frames ended the call",
                )
                self.assertTrue(
                    camera_recovered.wait(timeout=1.8),
                    "camera did not resume after its transient startup delay",
                )
                worker.join(timeout=2)

        self.assertFalse(worker.is_alive())
        self.assertEqual(failures, [])
        self.assertGreater(fake_socket.send_count, 1)
        self.assertEqual(frame_receives, [])

    def test_udp_stats_update_telemetry_without_claiming_call_ended(self):
        app = gui.ChatApp.__new__(gui.ChatApp)
        app.telemetry = mock.Mock()
        app._refresh_telemetry_status = mock.Mock()
        app.call_status = mock.Mock()
        app.call_status.winfo_exists.return_value = True

        app._handle_event({
            "type": "_call_media_stats", "udp_packet_loss_percent": None,
            "payload_bytes": 100, "elapsed_seconds": 1,
        })

        app.telemetry.record_payload.assert_called_once_with(
            100, duration_seconds=1,
        )
        app.call_status.configure.assert_not_called()


class FileTransferTests(unittest.TestCase):
    def test_sender_and_receiver_stream_binary_and_sanitize_path(self):
        payload = bytes(range(256)) * 1200
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            source = root / "source.bin"
            source.write_bytes(payload)
            download_folder = root / "downloads"
            sender, receiver_socket = socket.socketpair()
            send_result = {}
            failures = []

            def transmit():
                try:
                    send_result.update(send_file(
                        sender, source, threading.Lock(), {"to": "receiver"},
                    ))
                except Exception as exc:
                    failures.append(exc)

            worker = threading.Thread(target=transmit)
            worker.start()
            receiver = FileReceiver(folder=download_folder)
            try:
                started = receiver.start(protocol.recv_frame(receiver_socket))
                while True:
                    frame = protocol.recv_frame(receiver_socket)
                    if frame.frame_type == protocol.FILE_CHUNK:
                        receiver.add_chunk(frame)
                    elif frame.frame_type == protocol.FILE_COMPLETE:
                        completed = receiver.complete(frame)
                        break
                worker.join(timeout=3)
                self.assertFalse(worker.is_alive())
                self.assertEqual(failures, [])
                self.assertEqual(completed["size"], len(payload))
                self.assertEqual(completed["sha256"], hashlib.sha256(payload).hexdigest())
                self.assertEqual(completed["path"].read_bytes(), payload)
                self.assertEqual(started["path"].parent, download_folder)
                self.assertEqual(send_result["size"], len(payload))
            finally:
                receiver.close()
                sender.close()
                receiver_socket.close()

    def test_receiver_rejects_traversal_and_removes_incomplete_files(self):
        with tempfile.TemporaryDirectory() as temporary:
            receiver = FileReceiver(folder=Path(temporary) / "downloads")
            metadata = {
                "transfer_id": "safe-name", "filename": "..\\outside.txt",
                "size": 4, "from": "sender",
            }
            encoded = protocol.encode_frame(
                protocol.FILE_METADATA, {}, json.dumps(metadata).encode(),
            )
            left, right = socket.socketpair()
            try:
                left.sendall(encoded)
                started = receiver.start(protocol.recv_frame(right))
                self.assertEqual(started["filename"], "outside.txt")
                receiver.close()
                self.assertFalse(started["path"].exists())
            finally:
                left.close()
                right.close()

    def test_sender_rejects_oversized_files_before_transmission(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "big.bin"
            path.write_bytes(b"012345")
            left, right = socket.socketpair()
            try:
                with self.assertRaises(ValueError):
                    send_file(
                        left, path, threading.Lock(), {"code": "ABCDE1"}, max_bytes=5,
                    )
                right.settimeout(0.05)
                with self.assertRaises(socket.timeout):
                    right.recv(1)
            finally:
                left.close()
                right.close()


class TelemetryTests(unittest.TestCase):
    def test_rtt_throughput_and_udp_loss_metrics(self):
        metrics = PerformanceTelemetry("integration", number_of_clients=3)
        metrics.record_rtt(10)
        metrics.record_rtt(30)
        metrics.record_payload(1000, duration_seconds=2)
        metrics.packet_loss.observe(1)
        metrics.packet_loss.observe(2)
        metrics.packet_loss.observe(4)
        snapshot = metrics.snapshot()
        self.assertEqual(snapshot["average_rtt_ms"], 20)
        self.assertEqual(snapshot["throughput_kbps"], 4)
        self.assertAlmostEqual(snapshot["udp_packet_loss_percent"], 25)

    def test_packet_loss_tolerates_reordering_and_counts_duplicates(self):
        tracker = PacketLossTracker()
        for sequence in (10, 12, 11, 12):
            tracker.observe(sequence)
        self.assertEqual(tracker.missing_packets, 0)
        self.assertEqual(tracker.loss_percent, 0)
        self.assertEqual(tracker.out_of_order, 1)
        self.assertEqual(tracker.duplicates, 1)

    def test_csv_has_required_columns_and_appends_rows(self):
        metrics = PerformanceTelemetry("three-client-test", 3)
        metrics.record_rtt(12.5)
        metrics.record_payload(4096, duration_seconds=0.25)
        metrics.set_udp_packet_loss(2.5)
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "nested" / "telemetry.csv"
            metrics.save_csv(path)
            metrics.save_csv(path)
            with path.open(newline="", encoding="utf-8") as csv_file:
                rows = list(csv.DictReader(csv_file))
            self.assertEqual(len(rows), 2)
            self.assertEqual(rows[0]["Test name"], "three-client-test")
            self.assertEqual(rows[0]["Number of clients"], "3")
            self.assertEqual(rows[0]["Average RTT (ms)"], "12.500")
            self.assertEqual(rows[0]["Throughput (kbps)"], "131.072")
            self.assertEqual(rows[0]["UDP packet loss (%)"], "2.500")


class UdpMediaSimulationTests(unittest.TestCase):
    def test_udp_media_sequence_gaps_and_reordering_are_measurable(self):
        sender = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        receiver = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        receiver.bind(("127.0.0.1", 0))
        receiver.settimeout(1)
        tracker = PacketLossTracker()
        try:
            for sequence in (1, 3, 2, 5):
                packet = protocol.encode_media_packet(
                    protocol.VIDEO_STREAM, sequence, b"simulated-frame",
                )
                sender.sendto(packet, receiver.getsockname())
            for _ in range(4):
                packet, _ = receiver.recvfrom(protocol.MAX_MEDIA_DATAGRAM)
                media_type, sequence, timestamp, payload = protocol.decode_media_packet(packet)
                self.assertEqual(media_type, protocol.VIDEO_STREAM)
                self.assertGreater(timestamp, 0)
                self.assertEqual(payload, b"simulated-frame")
                tracker.observe(sequence)
        finally:
            sender.close()
            receiver.close()
        self.assertEqual(tracker.missing_packets, 1)
        self.assertEqual(tracker.loss_percent, 20)
        self.assertEqual(tracker.out_of_order, 1)

    def test_voice_workers_exchange_synthetic_audio_over_udp(self):
        output_counts = []
        output_lock = threading.Lock()

        class FakePortAudioError(Exception):
            pass

        class FakeInputStream:
            def __init__(self, **kwargs):
                pass

            def start(self):
                pass

            def read(self, frames):
                time.sleep(0.005)
                return (b"\x00\x01" * frames, False)

            def stop(self):
                pass

            def close(self):
                pass

        class FakeOutputStream:
            def __init__(self, **kwargs):
                self.frames = 0

            def start(self):
                pass

            def write(self, payload):
                self.frames += 1

            def stop(self):
                with output_lock:
                    output_counts.append(self.frames)

            def close(self):
                pass

        sounddevice = ModuleType("sounddevice")
        sounddevice.PortAudioError = FakePortAudioError
        sounddevice.RawInputStream = FakeInputStream
        sounddevice.RawOutputStream = FakeOutputStream

        def reserve_udp_port():
            sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
            sock.close()
            return port

        first_port, second_port = reserve_udp_port(), reserve_udp_port()
        failures = []

        def stop_after_short_run():
            time.sleep(0.3)
            return "q"

        def run_voice(my_port, peer_port):
            try:
                voice_runner.voice_call(my_port, "127.0.0.1", peer_port)
            except Exception as exc:
                failures.append(exc)

        with tempfile.TemporaryDirectory() as temporary:
            with mock.patch.dict("sys.modules", {"sounddevice": sounddevice}), \
                    mock.patch("builtins.input", side_effect=stop_after_short_run), \
                    mock.patch.object(
                        voice_runner, "TELEMETRY_CSV", Path(temporary) / "media.csv",
                    ):
                callers = [
                    threading.Thread(target=run_voice, args=(first_port, second_port)),
                    threading.Thread(target=run_voice, args=(second_port, first_port)),
                ]
                for caller in callers:
                    caller.start()
                for caller in callers:
                    caller.join(timeout=3)
                self.assertTrue(all(not caller.is_alive() for caller in callers))
        self.assertEqual(failures, [])
        self.assertEqual(len(output_counts), 2)
        self.assertTrue(all(count > 0 for count in output_counts))

    def test_video_workers_exchange_synthetic_frames_over_udp(self):
        frame_receivers = set()
        frame_lock = threading.Lock()

        class FakeCvError(Exception):
            pass

        class FakeCamera:
            def isOpened(self):
                return True

            def read(self):
                time.sleep(0.01)
                return True, b"synthetic-camera-frame"

            def release(self):
                pass

        class FakeEncodedFrame:
            def tobytes(self):
                return b"\xff\xd8synthetic-jpeg-frame\xff\xd9"

        cv2 = ModuleType("cv2")
        cv2.error = FakeCvError
        cv2.IMWRITE_JPEG_QUALITY = 1
        cv2.IMREAD_COLOR = 1
        cv2.VideoCapture = lambda device: FakeCamera()
        cv2.resize = lambda frame, size: frame
        cv2.imencode = lambda extension, frame, options: (True, FakeEncodedFrame())
        cv2.imdecode = lambda frame, mode: b"decoded-frame"
        def record_frame(title, frame):
            with frame_lock:
                frame_receivers.add(threading.current_thread().name)

        cv2.imshow = record_frame
        cv2.waitKey = lambda delay: -1
        cv2.destroyAllWindows = lambda: None
        numpy = ModuleType("numpy")
        numpy.uint8 = "uint8"
        numpy.frombuffer = lambda payload, dtype: payload

        def reserve_udp_port():
            sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
            sock.close()
            return port

        first_port, second_port = reserve_udp_port(), reserve_udp_port()
        failures = []

        def stop_after_short_run():
            time.sleep(0.3)
            return "q"

        def run_video(my_port, peer_port):
            try:
                video_runner.video_call(my_port, "127.0.0.1", peer_port)
            except Exception as exc:
                failures.append(exc)

        with tempfile.TemporaryDirectory() as temporary:
            with mock.patch.dict(
                    "sys.modules", {"cv2": cv2, "numpy": numpy}), \
                    mock.patch("builtins.input", side_effect=stop_after_short_run), \
                    mock.patch.object(
                        video_runner, "TELEMETRY_CSV", Path(temporary) / "media.csv",
                    ):
                callers = [
                    threading.Thread(target=run_video, args=(first_port, second_port)),
                    threading.Thread(target=run_video, args=(second_port, first_port)),
                ]
                for caller in callers:
                    caller.start()
                for caller in callers:
                    caller.join(timeout=3)
                self.assertTrue(all(not caller.is_alive() for caller in callers))
        self.assertEqual(failures, [])
        self.assertEqual(len(frame_receivers), 2)


class ProtocolTests(unittest.TestCase):
    def test_control_frame_round_trip(self):
        message = {"type": "msg", "code": "AB12CD", "text": "hello"}
        frame_type, header, payload = protocol.control_frame(message)
        encoded = protocol.encode_frame(frame_type, header, payload)
        left, right = socket.socketpair()
        try:
            def write_fragments():
                for byte in encoded:
                    left.sendall(bytes((byte,)))

            writer = threading.Thread(target=write_fragments)
            writer.start()
            received = protocol.recv_frame(right)
            writer.join()
            self.assertEqual(protocol.decode_control(received), message)
            self.assertEqual(received.frame_type, protocol.GROUP_MESSAGE)
        finally:
            left.close()
            right.close()

    def test_file_chunk_binary_round_trip(self):
        payload = bytes(range(256)) * 128
        encoded = protocol.encode_frame(
            protocol.FILE_CHUNK, {"transfer_id": "transfer-1", "offset": 0}, payload,
        )
        left, right = socket.socketpair()
        try:
            left.sendall(encoded)
            received = protocol.recv_frame(right)
            self.assertEqual(received.payload, payload)
            self.assertEqual(received.header["payload_length"], len(payload))
        finally:
            left.close()
            right.close()

    def test_rejects_bad_payload_length_and_oversized_chunk(self):
        header = json.dumps({
            "type": protocol.CONTROL, "payload_length": 1,
        }).encode("utf-8")
        body = protocol.HEADER_LENGTH.pack(len(header)) + header
        malformed = protocol.FRAME_PREFIX.pack(len(body)) + body
        left, right = socket.socketpair()
        try:
            left.sendall(malformed)
            with self.assertRaises(protocol.ProtocolError):
                protocol.recv_frame(right)
        finally:
            left.close()
            right.close()
        with self.assertRaises(protocol.ProtocolError):
            protocol.encode_frame(
                protocol.FILE_CHUNK, {}, b"x" * (protocol.MAX_FILE_CHUNK_BYTES + 1),
            )

    def test_udp_media_sequence_and_timestamp_round_trip(self):
        packet = protocol.encode_media_packet(
            protocol.VOICE_STREAM, 42, b"audio", timestamp=123.5,
        )
        media_type, sequence, timestamp, payload = protocol.decode_media_packet(packet)
        self.assertEqual(media_type, protocol.VOICE_STREAM)
        self.assertEqual(sequence, 42)
        self.assertEqual(timestamp, 123.5)
        self.assertEqual(payload, b"audio")

    def test_rejects_media_payload_length_mismatch(self):
        packet = bytearray(protocol.encode_media_packet(protocol.VIDEO_STREAM, 1, b"x"))
        packet[-1:] = b"yz"
        with self.assertRaises(protocol.ProtocolError):
            protocol.decode_media_packet(bytes(packet))

    def test_control_payload_type_must_match_frame_type(self):
        frame_type, header, payload = protocol.control_frame({
            "type": "private", "to": "alice", "text": "secret",
        })
        encoded = protocol.encode_frame(protocol.GROUP_MESSAGE, header, payload)
        left, right = socket.socketpair()
        try:
            left.sendall(encoded)
            received = protocol.recv_frame(right)
            self.assertNotEqual(frame_type, received.frame_type)
            with self.assertRaises(protocol.ProtocolError):
                protocol.decode_control(received)
        finally:
            left.close()
            right.close()

    def test_media_process_arguments_select_separate_call_entrypoints(self):
        for mode, own_port, peer_port in (
                ("voice", 6001, 6002), ("video", 7001, 7002)):
            command = build_media_command(mode, own_port, "192.0.2.10", peer_port)
            self.assertEqual(command[0], sys.executable)
            self.assertEqual(
                Path(command[1]).name,
                "call.py" if mode == "voice" else "video_call.py",
            )
            self.assertEqual(command[2:], [
                str(own_port), "192.0.2.10", str(peer_port),
            ])

    def test_media_process_arguments_reject_invalid_mode_or_port(self):
        with self.assertRaises(ValueError):
            build_media_command("audio", 6001, "192.0.2.10", 6002)
        with self.assertRaises(ValueError):
            build_media_command("voice", 0, "192.0.2.10", 6002)


if __name__ == "__main__":
    unittest.main()
