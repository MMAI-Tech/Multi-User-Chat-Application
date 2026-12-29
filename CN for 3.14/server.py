"""Threaded TCP chat server with isolated room/private routing and file relay."""

import hashlib
import csv
from dataclasses import dataclass
from datetime import datetime, timezone
import json
import logging
import math
from pathlib import Path, PurePath
import re
import secrets
import socket
import string
import struct
import sys
import threading
import time
import uuid
from types import SimpleNamespace


BASE_DIR = Path(__file__).resolve().parent
HOST = "0.0.0.0"
PORT = 12345
SERVER_HOST = HOST
SERVER_PORT = PORT
MAX_FILE_BYTES = 100 * 1024 * 1024
DOWNLOADS_DIR = BASE_DIR / "downloads"
LOGS_DIR = BASE_DIR / "logs"
TELEMETRY_CSV = LOGS_DIR / "telemetry.csv"
FRAME_PREFIX = struct.Struct("!I")
HEADER_LENGTH = struct.Struct("!H")
MAX_FRAME_BYTES = 4 * 1024 * 1024
MAX_HEADER_BYTES = 16 * 1024
MAX_FILE_CHUNK_BYTES = 64 * 1024
MEDIA_HEADER = struct.Struct("!4sBIdI")
MEDIA_MAGIC = b"NPUD"
MEDIA_VOICE = 1
MEDIA_VIDEO = 2
MAX_MEDIA_DATAGRAM = 60 * 1024
CONTROL = "CONTROL"
ACTIVE_CLIENT_LIST = "ACTIVE_CLIENT_LIST"
GROUP_MESSAGE = "GROUP_MESSAGE"
PRIVATE_MESSAGE = "PRIVATE_MESSAGE"
FILE_METADATA = "FILE_METADATA"
FILE_CHUNK = "FILE_CHUNK"
FILE_COMPLETE = "FILE_COMPLETE"
VOICE_STREAM = "VOICE_STREAM"
VIDEO_STREAM = "VIDEO_STREAM"
USERNAME_LIMIT = 48
GROUP_NAME_LIMIT = 80
MESSAGE_LIMIT = 16 * 1024
TRANSFER_ID_PATTERN = re.compile(r"^[A-Za-z0-9_-]{1,80}$")
_SOCKET_TIMEOUT = 300
logger = logging.getLogger(__name__)


def build_media_command(mode, my_port, other_ip, other_port):
    if mode not in ("voice", "video"):
        raise ValueError("Call mode must be voice or video.")
    for port in (my_port, other_port):
        if isinstance(port, bool) or not isinstance(port, int) or \
                not 1 <= port <= 65535:
            raise ValueError("Call ports must be between 1 and 65535.")
    if not isinstance(other_ip, str) or not other_ip.strip():
        raise ValueError("Peer IP address is required.")
    script_name = "call.py" if mode == "voice" else "video_call.py"
    return [
        sys.executable,
        str(BASE_DIR / script_name),
        str(my_port),
        other_ip,
        str(other_port),
    ]


class ProtocolError(ValueError):
    """Raised when a peer sends an invalid or oversized frame."""


@dataclass(frozen=True)
class Frame:
    frame_type: str
    header: dict
    payload: bytes


def _read_exact(sock, size):
    if size < 0:
        raise ProtocolError("Negative read length.")
    chunks = bytearray()
    while len(chunks) < size:
        chunk = sock.recv(size - len(chunks))
        if not chunk:
            if not chunks:
                raise EOFError("Peer closed the connection.")
            raise ProtocolError("Connection closed during a frame.")
        chunks.extend(chunk)
    return bytes(chunks)


def _validate_header(header, payload_length):
    if not isinstance(header, dict):
        raise ProtocolError("Frame header must be a JSON object.")
    frame_type = header.get("type")
    if not isinstance(frame_type, str) or not frame_type:
        raise ProtocolError("Frame type is missing.")
    declared_length = header.get("payload_length")
    if isinstance(declared_length, bool) or not isinstance(declared_length, int) or \
            declared_length != payload_length:
        raise ProtocolError("Frame payload length does not match its header.")
    if frame_type == FILE_CHUNK and payload_length > MAX_FILE_CHUNK_BYTES:
        raise ProtocolError("File chunk exceeds the configured chunk limit.")
    if frame_type in (CONTROL, ACTIVE_CLIENT_LIST, GROUP_MESSAGE, PRIVATE_MESSAGE,
                      FILE_METADATA, FILE_COMPLETE):
        if payload_length > MAX_FRAME_BYTES:
            raise ProtocolError("JSON payload exceeds the configured frame limit.")


def encode_frame(frame_type, header=None, payload=b""):
    payload = bytes(payload)
    values = dict(header or {})
    values["type"] = frame_type
    values["payload_length"] = len(payload)
    _validate_header(values, len(payload))
    encoded_header = json.dumps(
        values, separators=(",", ":"), ensure_ascii=True,
    ).encode("utf-8")
    if len(encoded_header) > MAX_HEADER_BYTES:
        raise ProtocolError("Frame header exceeds the configured limit.")
    body = HEADER_LENGTH.pack(len(encoded_header)) + encoded_header + payload
    if len(body) > MAX_FRAME_BYTES:
        raise ProtocolError("Frame exceeds the configured limit.")
    return FRAME_PREFIX.pack(len(body)) + body


def send_frame(sock, frame_type, header=None, payload=b""):
    sock.sendall(encode_frame(frame_type, header, payload))


def recv_frame(sock):
    body_length = FRAME_PREFIX.unpack(_read_exact(sock, FRAME_PREFIX.size))[0]
    if body_length < HEADER_LENGTH.size or body_length > MAX_FRAME_BYTES:
        raise ProtocolError("Invalid frame length.")
    header_length = HEADER_LENGTH.unpack(
        _read_exact(sock, HEADER_LENGTH.size)
    )[0]
    if header_length == 0 or header_length > MAX_HEADER_BYTES:
        raise ProtocolError("Invalid frame header length.")
    remaining = body_length - HEADER_LENGTH.size
    if header_length > remaining:
        raise ProtocolError("Frame header length exceeds frame length.")
    try:
        header = json.loads(_read_exact(sock, header_length).decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ProtocolError("Invalid JSON frame header.") from exc
    payload_length = remaining - header_length
    _validate_header(header, payload_length)
    payload = _read_exact(sock, payload_length)
    return Frame(header["type"], header, payload)


_MESSAGE_FRAMES = {
    "users": ACTIVE_CLIENT_LIST,
    "msg": GROUP_MESSAGE,
    "private": PRIVATE_MESSAGE,
}


def control_frame(message):
    if not isinstance(message, dict):
        raise ProtocolError("Control message must be an object.")
    kind = message.get("type")
    if not isinstance(kind, str):
        raise ProtocolError("Control message type is missing.")
    frame_type = _MESSAGE_FRAMES.get(kind, CONTROL)
    body = json.dumps(message, separators=(",", ":"), ensure_ascii=True).encode("utf-8")
    return frame_type, {}, body


def send_control(sock, message):
    frame_type, header, payload = control_frame(message)
    send_frame(sock, frame_type, header, payload)


def decode_control(frame):
    if frame.frame_type not in (CONTROL, ACTIVE_CLIENT_LIST, GROUP_MESSAGE,
                                PRIVATE_MESSAGE):
        raise ProtocolError("Expected a control-message frame.")
    try:
        message = json.loads(frame.payload.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ProtocolError("Invalid control-message payload.") from exc
    if not isinstance(message, dict) or not isinstance(message.get("type"), str):
        raise ProtocolError("Control-message payload must contain a type.")
    if _MESSAGE_FRAMES.get(message["type"], CONTROL) != frame.frame_type:
        raise ProtocolError("Control-message type does not match its frame type.")
    return message


def encode_media_packet(media_type, sequence, payload, timestamp=None):
    if media_type not in (VOICE_STREAM, VIDEO_STREAM):
        raise ProtocolError("Unsupported UDP media type.")
    if isinstance(sequence, bool) or not isinstance(sequence, int) or \
            not 0 <= sequence <= 0xFFFFFFFF:
        raise ProtocolError("Media sequence number is out of range.")
    payload = bytes(payload)
    if len(payload) + MEDIA_HEADER.size > MAX_MEDIA_DATAGRAM:
        raise ProtocolError("UDP media datagram exceeds the safe size limit.")
    timestamp = time.monotonic() if timestamp is None else float(timestamp)
    if not math.isfinite(timestamp):
        raise ProtocolError("Media timestamp must be finite.")
    type_code = MEDIA_VOICE if media_type == VOICE_STREAM else MEDIA_VIDEO
    return MEDIA_HEADER.pack(MEDIA_MAGIC, type_code, sequence, timestamp,
                             len(payload)) + payload


def decode_media_packet(datagram):
    if len(datagram) < MEDIA_HEADER.size or len(datagram) > MAX_MEDIA_DATAGRAM:
        raise ProtocolError("Invalid UDP media datagram length.")
    magic, type_code, sequence, timestamp, payload_length = MEDIA_HEADER.unpack(
        datagram[:MEDIA_HEADER.size]
    )
    if magic != MEDIA_MAGIC or type_code not in (MEDIA_VOICE, MEDIA_VIDEO):
        raise ProtocolError("Invalid UDP media packet header.")
    if not math.isfinite(timestamp):
        raise ProtocolError("Invalid UDP media timestamp.")
    payload = datagram[MEDIA_HEADER.size:]
    if payload_length != len(payload):
        raise ProtocolError("UDP media payload length mismatch.")
    media_type = VOICE_STREAM if type_code == MEDIA_VOICE else VIDEO_STREAM
    return media_type, sequence, timestamp, payload


protocol = SimpleNamespace(
    FRAME_PREFIX=FRAME_PREFIX,
    HEADER_LENGTH=HEADER_LENGTH,
    MAX_FRAME_BYTES=MAX_FRAME_BYTES,
    MAX_HEADER_BYTES=MAX_HEADER_BYTES,
    MAX_FILE_CHUNK_BYTES=MAX_FILE_CHUNK_BYTES,
    MEDIA_HEADER=MEDIA_HEADER,
    MEDIA_MAGIC=MEDIA_MAGIC,
    MEDIA_VOICE=MEDIA_VOICE,
    MEDIA_VIDEO=MEDIA_VIDEO,
    MAX_MEDIA_DATAGRAM=MAX_MEDIA_DATAGRAM,
    CONTROL=CONTROL,
    ACTIVE_CLIENT_LIST=ACTIVE_CLIENT_LIST,
    GROUP_MESSAGE=GROUP_MESSAGE,
    PRIVATE_MESSAGE=PRIVATE_MESSAGE,
    FILE_METADATA=FILE_METADATA,
    FILE_CHUNK=FILE_CHUNK,
    FILE_COMPLETE=FILE_COMPLETE,
    VOICE_STREAM=VOICE_STREAM,
    VIDEO_STREAM=VIDEO_STREAM,
    ProtocolError=ProtocolError,
    Frame=Frame,
    encode_frame=encode_frame,
    send_frame=send_frame,
    recv_frame=recv_frame,
    control_frame=control_frame,
    send_control=send_control,
    decode_control=decode_control,
    encode_media_packet=encode_media_packet,
    decode_media_packet=decode_media_packet,
)


CSV_COLUMNS = (
    "Timestamp",
    "Test name",
    "Number of clients",
    "Average RTT (ms)",
    "Throughput (kbps)",
    "UDP packet loss (%)",
)


class PacketLossTracker:
    """Track gaps in a bounded window, including late and reordered packets."""

    _WINDOW_SIZE = 4096

    def __init__(self):
        self._lock = threading.Lock()
        self._first = None
        self._highest = None
        self._seen = set()
        self._missing = set()
        self._permanent_missing = 0
        self.out_of_order = 0
        self.duplicates = 0

    def observe(self, sequence):
        if isinstance(sequence, bool) or not isinstance(sequence, int) or sequence < 0:
            raise ValueError("Sequence number must be a non-negative integer.")
        with self._lock:
            if sequence in self._seen:
                self.duplicates += 1
                return
            if self._first is None:
                self._first = self._highest = sequence
                self._seen.add(sequence)
                return
            if sequence > self._highest:
                threshold = max(self._first, sequence - self._WINDOW_SIZE + 1)
                finalized = {value for value in self._missing if value < threshold}
                self._permanent_missing += len(finalized)
                self._missing.difference_update(finalized)
                gap_start = self._highest + 1
                gap_end = min(sequence - 1, threshold - 1)
                if gap_end >= gap_start:
                    self._permanent_missing += gap_end - gap_start + 1
                self._missing.update(range(max(gap_start, threshold), sequence))
                self._seen = {value for value in self._seen if value >= threshold}
                self._seen.add(sequence)
                self._highest = sequence
                return
            self.out_of_order += 1
            if sequence < self._first:
                threshold = max(sequence, self._highest - self._WINDOW_SIZE + 1)
                gap_start = sequence + 1
                gap_end = self._first - 1
                if gap_end < threshold:
                    self._missing.update(range(gap_start, gap_end + 1))
                else:
                    self._permanent_missing += max(0, threshold - gap_start)
                    self._missing.update(range(max(gap_start, threshold), gap_end + 1))
                self._first = sequence
            elif sequence in self._missing:
                self._missing.remove(sequence)
            elif sequence < self._highest - self._WINDOW_SIZE + 1:
                self.duplicates += 1
                return
            self._seen.add(sequence)

    @property
    def missing_packets(self):
        with self._lock:
            if self._first is None or self._highest is None:
                return 0
            return self._permanent_missing + len(self._missing)

    @property
    def loss_percent(self):
        with self._lock:
            if self._first is None or self._highest is None:
                return None
            expected = self._highest - self._first + 1
            missing = self._permanent_missing + len(self._missing)
            return missing / expected * 100.0 if expected else 0.0


class PerformanceTelemetry:
    """Accumulate RTT, application-byte throughput and UDP loss for one run."""

    def __init__(self, test_name="chat", number_of_clients=1):
        self.test_name = str(test_name)
        self.number_of_clients = int(number_of_clients)
        self._lock = threading.Lock()
        self._rtt_total = 0.0
        self._rtt_count = 0
        self._payload_bytes = 0
        self._started_at = None
        self._elapsed_seconds = 0.0
        self._udp_loss = None
        self.packet_loss = PacketLossTracker()

    def record_rtt(self, milliseconds):
        value = float(milliseconds)
        if value < 0:
            raise ValueError("RTT cannot be negative.")
        with self._lock:
            self._rtt_total += value
            self._rtt_count += 1

    def record_payload(self, byte_count, timestamp=None, duration_seconds=None):
        if isinstance(byte_count, bool) or not isinstance(byte_count, int) or byte_count < 0:
            raise ValueError("Payload byte count must be a non-negative integer.")
        timestamp = time.monotonic() if timestamp is None else float(timestamp)
        if duration_seconds is not None and float(duration_seconds) < 0:
            raise ValueError("Transfer duration cannot be negative.")
        with self._lock:
            self._payload_bytes += byte_count
            if duration_seconds is not None:
                self._elapsed_seconds += float(duration_seconds)
            elif self._started_at is None:
                self._started_at = timestamp

    def set_udp_packet_loss(self, loss_percent):
        value = float(loss_percent)
        if not 0 <= value <= 100:
            raise ValueError("UDP packet loss must be between 0 and 100.")
        with self._lock:
            self._udp_loss = value

    def snapshot(self):
        with self._lock:
            average_rtt = self._rtt_total / self._rtt_count if self._rtt_count else None
            elapsed = self._elapsed_seconds
            if elapsed <= 0 and self._started_at is not None:
                elapsed = time.monotonic() - self._started_at
            throughput = self._payload_bytes * 8 / 1000 / elapsed if elapsed > 0 else None
            udp_loss = self._udp_loss
            payload_bytes = self._payload_bytes
        return {
            "average_rtt_ms": average_rtt,
            "throughput_kbps": throughput,
            "udp_packet_loss_percent": (
                self.packet_loss.loss_percent if udp_loss is None else udp_loss
            ),
            "payload_bytes": payload_bytes,
            "elapsed_seconds": elapsed,
        }

    def save_csv(self, path, test_name=None, number_of_clients=None):
        values = self.snapshot()
        row = {
            "Timestamp": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "Test name": test_name or self.test_name,
            "Number of clients": (
                self.number_of_clients if number_of_clients is None
                else int(number_of_clients)
            ),
            "Average RTT (ms)": _format_value(values["average_rtt_ms"]),
            "Throughput (kbps)": _format_value(values["throughput_kbps"]),
            "UDP packet loss (%)": _format_value(values["udp_packet_loss_percent"]),
        }
        path = Path(path)
        path.parent.mkdir(parents=True, exist_ok=True)
        with self._lock:
            needs_header = not path.exists() or path.stat().st_size == 0
            with path.open("a", newline="", encoding="utf-8") as csv_file:
                writer = csv.DictWriter(csv_file, fieldnames=CSV_COLUMNS)
                if needs_header:
                    writer.writeheader()
                writer.writerow(row)
        return row


def _format_value(value):
    return "" if value is None else format(value, ".3f")


_TRANSFER_ID_PATTERN = re.compile(r"^[A-Za-z0-9_-]{1,80}$")


def _safe_filename(value):
    if not isinstance(value, str):
        raise ValueError("File name must be text.")
    name = value.replace("\\", "/").split("/")[-1]
    if (name in ("", ".", "..") or len(name) > 255 or
            any(ord(character) < 32 or character in '<>:"|?*' for character in name)):
        raise ValueError("Invalid file name.")
    try:
        name.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise ValueError("File name contains invalid text.") from exc
    return name


def _new_output_path(folder, filename):
    folder = Path(folder)
    folder.mkdir(parents=True, exist_ok=True)
    name = _safe_filename(filename)
    candidate = folder / name
    stem, suffix = candidate.stem, candidate.suffix
    counter = 1
    while True:
        if counter > 1:
            candidate = folder / "{} ({}){}".format(stem, counter, suffix)
        try:
            return candidate, candidate.open("xb")
        except FileExistsError:
            counter += 1


def send_file(sock, path, send_lock, destination, progress=None, max_bytes=MAX_FILE_BYTES):
    path = Path(path)
    size = path.stat().st_size
    if size > max_bytes:
        raise ValueError("File exceeds the configured size limit.")
    if not isinstance(destination, dict) or \
            (("to" in destination) == ("code" in destination)):
        raise ValueError("Choose exactly one file recipient or group.")
    transfer_id = uuid.uuid4().hex
    metadata = {
        "transfer_id": transfer_id,
        "filename": _safe_filename(path.name),
        "size": size,
    }
    metadata.update(destination)
    digest = hashlib.sha256()
    sent = 0
    started = time.monotonic()
    lock_context = send_lock if send_lock is not None else threading.Lock()
    with lock_context:
        send_frame(
            sock, FILE_METADATA, {},
            json.dumps(metadata, separators=(",", ":"), ensure_ascii=True).encode("utf-8"),
        )
        try:
            with path.open("rb") as source:
                while True:
                    chunk = source.read(MAX_FILE_CHUNK_BYTES)
                    if not chunk:
                        break
                    if sent + len(chunk) > size:
                        raise ValueError("File changed while it was being sent.")
                    send_frame(
                        sock, FILE_CHUNK,
                        {"transfer_id": transfer_id, "offset": sent}, chunk,
                    )
                    digest.update(chunk)
                    sent += len(chunk)
                    if progress is not None:
                        progress(sent, size)
        except (OSError, ValueError):
            try:
                send_control(sock, {"type": "file_cancel", "transfer_id": transfer_id})
            except OSError:
                pass
            raise
        if sent != size:
            try:
                send_control(sock, {"type": "file_cancel", "transfer_id": transfer_id})
            except OSError:
                pass
            raise ValueError("File changed while it was being sent.")
        send_frame(
            sock, FILE_COMPLETE, {},
            json.dumps({
                "transfer_id": transfer_id,
                "size": size,
                "sha256": digest.hexdigest(),
            }, separators=(",", ":")).encode("utf-8"),
        )
    return {
        "transfer_id": transfer_id,
        "filename": metadata["filename"],
        "size": size,
        "sha256": digest.hexdigest(),
        "elapsed_seconds": time.monotonic() - started,
    }


class FileReceiver:
    """Maintain separate in-progress download files and validate their hashes."""

    def __init__(self, folder=DOWNLOADS_DIR, max_bytes=MAX_FILE_BYTES, progress=None):
        self.folder = Path(folder)
        self.max_bytes = max_bytes
        self.progress = progress
        self.transfers = {}

    def start(self, frame):
        if frame.frame_type != FILE_METADATA:
            raise ProtocolError("Expected file metadata.")
        try:
            metadata = json.loads(frame.payload.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ProtocolError("Invalid file metadata.") from exc
        if not isinstance(metadata, dict):
            raise ProtocolError("File metadata must be an object.")
        transfer_id = metadata.get("transfer_id")
        if not isinstance(transfer_id, str) or not _TRANSFER_ID_PATTERN.fullmatch(transfer_id):
            raise ProtocolError("Invalid file transfer identifier.")
        size = metadata.get("size")
        if isinstance(size, bool) or not isinstance(size, int) or \
                size < 0 or size > self.max_bytes:
            raise ProtocolError("File exceeds the configured size limit.")
        if transfer_id in self.transfers:
            raise ProtocolError("Duplicate file transfer identifier.")
        filename = _safe_filename(metadata.get("filename"))
        path, output = _new_output_path(self.folder, filename)
        self.transfers[transfer_id] = {
            "filename": filename, "size": size, "offset": 0,
            "digest": hashlib.sha256(), "path": path, "output": output,
            "sender": metadata.get("from", "unknown"),
            "code": metadata.get("code"), "recipient": metadata.get("to"),
        }
        return {
            "transfer_id": transfer_id, "filename": filename, "size": size,
            "from": metadata.get("from", "unknown"), "path": path,
            "code": metadata.get("code"), "to": metadata.get("to"),
        }

    def add_chunk(self, frame):
        if frame.frame_type != FILE_CHUNK:
            raise ProtocolError("Expected a file chunk.")
        transfer_id = frame.header.get("transfer_id")
        if not isinstance(transfer_id, str):
            raise ProtocolError("Invalid file transfer identifier.")
        transfer = self.transfers.get(transfer_id)
        if transfer is None:
            raise ProtocolError("Chunk references an unknown transfer.")
        offset = frame.header.get("offset")
        if isinstance(offset, bool) or offset != transfer["offset"]:
            self.abort(transfer_id)
            raise ProtocolError("File chunk offset mismatch.")
        if transfer["offset"] + len(frame.payload) > transfer["size"]:
            self.abort(transfer_id)
            raise ProtocolError("File data exceeded the declared size.")
        transfer["output"].write(frame.payload)
        transfer["digest"].update(frame.payload)
        transfer["offset"] += len(frame.payload)
        if self.progress is not None:
            self.progress(transfer_id, transfer["offset"], transfer["size"])
        return transfer["offset"], transfer["size"]

    def complete(self, frame):
        if frame.frame_type != FILE_COMPLETE:
            raise ProtocolError("Expected file completion.")
        try:
            result = json.loads(frame.payload.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ProtocolError("Invalid file completion payload.") from exc
        if not isinstance(result, dict):
            raise ProtocolError("File completion payload must be an object.")
        transfer_id = result.get("transfer_id")
        if not isinstance(transfer_id, str):
            raise ProtocolError("Invalid file transfer identifier.")
        transfer = self.transfers.get(transfer_id)
        if transfer is None:
            raise ProtocolError("Completion references an unknown transfer.")
        digest = transfer["digest"].hexdigest()
        if (transfer["offset"] != transfer["size"] or
                result.get("size") != transfer["size"] or
                result.get("sha256") != digest):
            self.abort(transfer_id)
            raise ProtocolError("Received file failed size or SHA-256 validation.")
        transfer["output"].flush()
        transfer["output"].close()
        del self.transfers[transfer_id]
        return {
            "transfer_id": transfer_id, "filename": transfer["filename"],
            "size": transfer["size"], "sha256": digest,
            "from": transfer["sender"], "path": transfer["path"],
            "code": transfer["code"], "to": transfer["recipient"],
        }

    def abort(self, transfer_id):
        transfer = self.transfers.pop(transfer_id, None)
        if transfer is None:
            return
        try:
            transfer["output"].close()
        finally:
            try:
                transfer["path"].unlink()
            except OSError:
                pass

    def close(self):
        for transfer_id in list(self.transfers):
            self.abort(transfer_id)


class ClientConnection:
    def __init__(self, sock, address):
        self.sock = sock
        self.address = address
        self.username = None
        self.send_lock = threading.Lock()
        self.legacy = False


class IncomingTransfer:
    def __init__(self, sender, transfer_id, filename, size, target, code):
        self.sender = sender
        self.transfer_id = transfer_id
        self.filename = filename
        self.size = size
        self.target = target
        self.code = code
        self.offset = 0
        self.digest = hashlib.sha256()
        self.recipients = []


class ChatServer:
    """Owns all shared server state and the lifetime of connected sockets."""

    def __init__(self, host=HOST, port=PORT, max_file_bytes=MAX_FILE_BYTES):
        self.host = host
        self.port = port
        self.max_file_bytes = max_file_bytes
        self.lock = threading.RLock()
        self.clients = {}
        self.connections = set()
        self.groups = {}
        self.transfers = {}
        self.pending_acks = {}
        self.stop_event = threading.Event()
        self.listener = None
        self.accept_thread = None
        self.handler_threads = set()

    def _bind(self):
        listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        listener.bind((self.host, self.port))
        listener.listen()
        listener.settimeout(0.5)
        self.listener = listener
        self.port = listener.getsockname()[1]

    def serve_forever(self):
        if self.listener is None:
            self._bind()
        print("Chat server running on port", self.port)
        self._accept_loop()

    def start_in_thread(self):
        """Bind and start accepting clients; useful for tests and embedded use."""
        self._bind()
        self.accept_thread = threading.Thread(target=self._accept_loop, daemon=True)
        self.accept_thread.start()
        return self.port

    def _accept_loop(self):
        listener = self.listener
        while not self.stop_event.is_set():
            try:
                sock, address = listener.accept()
            except socket.timeout:
                continue
            except OSError:
                if self.stop_event.is_set():
                    break
                raise
            sock.settimeout(_SOCKET_TIMEOUT)
            client = ClientConnection(sock, address)
            thread = threading.Thread(target=self._handle_client, args=(client,), daemon=True)
            with self.lock:
                self.connections.add(client)
                self.handler_threads.add(thread)
            thread.start()

    def close(self):
        self.stop_event.set()
        listener = self.listener
        self.listener = None
        if listener is not None:
            try:
                listener.close()
            except OSError:
                pass
        with self.lock:
            clients = list(self.connections)
        for client in clients:
            self._close_client_socket(client)
        if self.accept_thread is not None and self.accept_thread is not threading.current_thread():
            self.accept_thread.join(timeout=2)
        with self.lock:
            threads = list(self.handler_threads)
        for thread in threads:
            if thread is not threading.current_thread():
                thread.join(timeout=2)

    @staticmethod
    def _close_client_socket(client):
        try:
            client.sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        try:
            client.sock.close()
        except OSError:
            pass

    @staticmethod
    def _safe_filename(filename):
        if not isinstance(filename, str):
            raise ValueError("File name must be text.")
        name = PurePath(filename.replace("\\", "/")).name
        if name in ("", ".", "..") or len(name) > 255 or any(
                ord(character) < 32 or character in '<>:"|?*' for character in name):
            raise ValueError("Invalid file name.")
        if name.split(".", 1)[0].upper() in {
                "CON", "PRN", "AUX", "NUL",
                "COM1", "COM2", "COM3", "COM4", "COM5", "COM6", "COM7", "COM8", "COM9",
                "LPT1", "LPT2", "LPT3", "LPT4", "LPT5", "LPT6", "LPT7", "LPT8", "LPT9",
        }:
            raise ValueError("File name is reserved by the operating system.")
        if not ChatServer._valid_unicode(name):
            raise ValueError("File name contains invalid text.")
        return name

    @staticmethod
    def _valid_unicode(value):
        try:
            value.encode("utf-8")
            return True
        except UnicodeEncodeError:
            return False

    @staticmethod
    def _new_code(groups):
        alphabet = string.ascii_uppercase + string.digits
        while True:
            code = "".join(secrets.choice(alphabet) for _ in range(6))
            if code not in groups:
                return code

    def _send(self, client, message):
        with client.send_lock:
            if client.legacy:
                encoded = json.dumps(message, separators=(",", ":"), ensure_ascii=True)
                client.sock.sendall((encoded + "\n").encode("utf-8"))
            else:
                protocol.send_control(client.sock, message)

    def _send_frame(self, client, frame_type, header, payload=b""):
        if client.legacy:
            raise OSError("Binary file transfer requires a framed-protocol client.")
        with client.send_lock:
            protocol.send_frame(client.sock, frame_type, header, payload)

    @staticmethod
    def _recv_legacy_line(sock, first_byte):
        line = bytearray(first_byte)
        while True:
            if len(line) > 32 * 1024:
                raise protocol.ProtocolError("Legacy control message is too large.")
            if line.endswith(b"\n"):
                return bytes(line[:-1]).rstrip(b"\r")
            byte = sock.recv(1)
            if not byte:
                if line:
                    return bytes(line).rstrip(b"\r")
                raise EOFError("Peer closed the connection.")
            line.extend(byte)

    def _handle_legacy_client(self, client):
        while not self.stop_event.is_set():
            first = client.sock.recv(1)
            if not first:
                raise EOFError("Peer closed the connection.")
            try:
                message = json.loads(self._recv_legacy_line(client.sock, first).decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise protocol.ProtocolError("Invalid legacy JSON message.") from exc
            if not isinstance(message, dict):
                raise protocol.ProtocolError("Legacy message must be a JSON object.")
            self._handle_control(client, message)

    def _send_error(self, client, text):
        try:
            self._send(client, {"type": "system", "text": text})
        except OSError:
            self._close_client_socket(client)

    def _online_list(self):
        with self.lock:
            names = sorted(self.clients)
            clients = list(self.clients.values())
        for client in clients:
            try:
                self._send(client, {"type": "users", "list": names})
            except OSError:
                self._close_client_socket(client)

    def _group_recipients(self, code, include_sender=None):
        with self.lock:
            group = self.groups.get(code)
            if group is None:
                return None
            return [
                self.clients[name] for name in group["members"]
                if name != include_sender and name in self.clients
            ]

    def _send_group(self, code, message, include_sender=True, sender=None):
        recipients = self._group_recipients(
            code, None if include_sender else sender,
        )
        if recipients is None:
            return False
        for client in recipients:
            try:
                self._send(client, message)
            except OSError:
                self._close_client_socket(client)
        return True

    def _active_file_recipients(self, transfer):
        with self.lock:
            if transfer.code is not None:
                group = self.groups.get(transfer.code)
                if group is None:
                    return []
                authorized = group["members"]
            else:
                authorized = {transfer.target}
            return [
                client for client in transfer.recipients
                if client.username in authorized and
                self.clients.get(client.username) is client
            ]

    def _relay_file_frame(self, transfer, frame_type, header, payload=b""):
        recipients = self._active_file_recipients(transfer)
        departed = [recipient for recipient in transfer.recipients
                    if recipient not in recipients]
        for recipient in departed:
            try:
                self._send(recipient, {
                    "type": "transfer_failed",
                    "transfer_id": transfer.transfer_id,
                    "text": "File transfer stopped because the recipient left the room.",
                })
            except OSError:
                self._close_client_socket(recipient)
        failed = []
        for recipient in recipients:
            try:
                self._send_frame(recipient, frame_type, header, payload)
            except OSError:
                failed.append(recipient)
                self._close_client_socket(recipient)
        if failed:
            recipients = [recipient for recipient in recipients if recipient not in failed]
        transfer.recipients = recipients

    def _handle_control(self, client, message):
        kind = message.get("type")
        username = client.username
        if username is None:
            if kind != "login":
                self._send_error(client, "Please log in first.")
                return
            self._login(client, message)
            return
        if kind == "login":
            self._send_error(client, "You are already logged in.")
        elif kind == "create":
            self._create_group(client, message)
        elif kind == "join":
            self._join_group(client, message)
        elif kind == "leave":
            self._leave_group(client, message)
        elif kind == "msg":
            self._group_message(client, message)
        elif kind == "private":
            self._private_message(client, message)
        elif kind == "ack":
            self._ack(client, message)
        elif kind == "call":
            self._call(client, message)
        elif kind == "accept":
            self._forward_call(client, message, "call_accepted")
        elif kind == "reject":
            self._forward_call(client, message, "call_rejected")
        elif kind == "hangup":
            self._forward_call(client, message, "call_ended")
        elif kind == "file_cancel":
            self._cancel_file(client, message)
        elif kind == "file":
            self._send_error(
                client, "File sharing now uses the framed binary transfer protocol.",
            )
        else:
            self._send_error(client, "Unsupported message type.")

    def _login(self, client, message):
        raw_username = message.get("username")
        username = raw_username.strip() if isinstance(raw_username, str) else ""
        if (not username or len(username) > USERNAME_LIMIT or
                not self._valid_unicode(username) or
                any(ord(character) < 32 for character in username)):
            self._send(client, {
                "type": "login_failed",
                "text": "Name must be 1-48 characters without control characters.",
            })
            return
        with self.lock:
            if username in self.clients:
                error = "That name is taken. Try another."
            else:
                client.username = username
                self.clients[username] = client
                error = None
        if error:
            self._send(client, {"type": "login_failed", "text": error})
            return
        self._send(client, {"type": "system", "text": "Welcome " + username + "!"})
        self._online_list()

    def _create_group(self, client, message):
        name = message.get("name")
        name = name.strip() if isinstance(name, str) else ""
        if not name or len(name) > GROUP_NAME_LIMIT or not self._valid_unicode(name):
            self._send_error(client, "Group names must be 1-80 characters.")
            return
        with self.lock:
            code = self._new_code(self.groups)
            self.groups[code] = {"name": name, "members": {client.username}}
        self._send(client, {"type": "created", "code": code, "name": name})

    def _join_group(self, client, message):
        code = message.get("code")
        if not isinstance(code, str):
            self._send_error(client, "Invalid group code.")
            return
        code = code.strip().upper()
        with self.lock:
            group = self.groups.get(code)
            if group is not None:
                group["members"].add(client.username)
                name = group["name"]
        if group is None:
            self._send_error(client, "Invalid group code.")
            return
        self._send(client, {"type": "joined", "code": code, "name": name})
        self._send_group(code, {
            "type": "system", "text": client.username + " joined " + name,
        })

    def _leave_group(self, client, message):
        code = message.get("code")
        if not isinstance(code, str):
            self._send_error(client, "Invalid group code.")
            return
        code = code.strip().upper()
        with self.lock:
            group = self.groups.get(code)
            is_member = group is not None and client.username in group["members"]
            if is_member:
                group["members"].discard(client.username)
                name = group["name"]
                if not group["members"]:
                    del self.groups[code]
        if not is_member:
            self._send_error(client, "You are not in group " + code + ".")
            return
        self._send(client, {"type": "left", "code": code})
        self._send_group(code, {
            "type": "system", "text": client.username + " left " + name,
        })

    def _group_message(self, client, message):
        code = message.get("code")
        text = message.get("text")
        message_id = message.get("message_id")
        if (not isinstance(code, str) or not isinstance(text, str) or
                not self._valid_unicode(text) or
                len(text.encode("utf-8")) > MESSAGE_LIMIT or
                not isinstance(message_id, str)):
            self._send_error(client, "Invalid group message.")
            return
        code = code.strip().upper()
        with self.lock:
            group = self.groups.get(code)
            is_member = group is not None and client.username in group["members"]
        if not is_member:
            self._send(client, {
                "type": "delivery_failed", "message_id": message_id[:100],
                "text": "You are not in group " + code + ".",
            })
            return
        message_id = message_id[:100]
        self._track_ack(client.username, message_id, group["members"])
        self._send_group(code, {
            "type": "msg", "code": code, "from": client.username,
            "text": text, "message_id": message_id,
        })

    def _private_message(self, client, message):
        target_name = message.get("to")
        text = message.get("text")
        message_id = message.get("message_id")
        if (not isinstance(target_name, str) or not isinstance(text, str) or
                not self._valid_unicode(text) or
                len(text.encode("utf-8")) > MESSAGE_LIMIT or
                not isinstance(message_id, str)):
            self._send_error(client, "Invalid private message.")
            return
        with self.lock:
            target = self.clients.get(target_name)
        if target is None:
            self._send(client, {
                "type": "delivery_failed", "message_id": message_id[:100],
                "text": target_name + " is not online.",
            })
            return
        message_id = message_id[:100]
        self._track_ack(client.username, message_id, {target_name})
        try:
            self._send(target, {
                "type": "private", "from": client.username,
                "text": text, "message_id": message_id,
            })
        except OSError:
            self._send(client, {
                "type": "delivery_failed", "message_id": message_id,
                "text": target_name + " is not available.",
            })
            self._close_client_socket(target)

    def _track_ack(self, sender, message_id, recipient_names):
        with self.lock:
            self.pending_acks[(sender, message_id)] = set(recipient_names)

    def _ack(self, client, message):
        target_name = message.get("to")
        message_id = message.get("message_id")
        if not isinstance(target_name, str) or not isinstance(message_id, str):
            return
        with self.lock:
            pending = self.pending_acks.get((target_name, message_id))
            if pending is None or client.username not in pending:
                return
            pending.discard(client.username)
            if not pending:
                del self.pending_acks[(target_name, message_id)]
            target = self.clients.get(target_name)
        if target is not None:
            self._send(target, {"type": "ack", "message_id": message_id})

    def _call(self, client, message):
        target_name = message.get("to")
        port = message.get("port")
        mode = message.get("mode", "voice")
        if (not isinstance(target_name, str) or isinstance(port, bool) or
                not isinstance(port, int) or not 1 <= port <= 65535 or
                mode not in ("voice", "video")):
            self._send_error(client, "Invalid call request.")
            return
        with self.lock:
            target = self.clients.get(target_name)
        if target is None:
            self._send_error(client, target_name + " is not online.")
            return
        try:
            self._send(target, {
                "type": "incoming_call", "from": client.username,
                "ip": client.address[0], "port": port, "mode": mode,
            })
        except OSError:
            self._send_error(client, target_name + " is not available.")
            self._close_client_socket(target)

    def _forward_call(self, client, message, result_type):
        target_name = message.get("to")
        if not isinstance(target_name, str):
            self._send_error(client, "Invalid call recipient.")
            return
        with self.lock:
            target = self.clients.get(target_name)
        if target is None:
            self._send_error(client, target_name + " is not online.")
            return
        result = {"type": result_type, "from": client.username}
        if result_type == "call_accepted":
            port = message.get("port")
            mode = message.get("mode", "voice")
            if isinstance(port, bool) or not isinstance(port, int) or \
                    not 1 <= port <= 65535 or mode not in ("voice", "video"):
                self._send_error(client, "Invalid call response.")
                return
            result.update({
                "ip": client.address[0], "port": port, "mode": mode,
            })
        self._send(target, result)

    def _file_metadata(self, client, frame):
        try:
            metadata = json.loads(frame.payload.decode("utf-8"))
            if not isinstance(metadata, dict):
                raise ValueError("File metadata must be an object.")
            transfer_id = metadata.get("transfer_id")
            filename = self._safe_filename(metadata.get("filename"))
            size = metadata.get("size")
            target = metadata.get("to")
            code = metadata.get("code")
            if not isinstance(transfer_id, str) or not TRANSFER_ID_PATTERN.fullmatch(transfer_id):
                raise ValueError("Invalid file transfer identifier.")
            if isinstance(size, bool) or not isinstance(size, int) or \
                    size < 0 or size > self.max_file_bytes:
                raise ValueError("File exceeds the configured size limit.")
            if (target is None) == (code is None):
                raise ValueError("Choose exactly one file recipient or group.")
            if code is not None:
                if not isinstance(code, str) or not code.strip():
                    raise ValueError("Invalid group code.")
                code = code.strip().upper()
            recipients = self._resolve_file_recipients(client, target, code)
            transfer = IncomingTransfer(
                client.username, transfer_id, filename, size, target, code,
            )
            transfer.recipients = recipients
            key = (client.username, transfer_id)
            with self.lock:
                if key in self.transfers:
                    raise ValueError("Duplicate file transfer identifier.")
                self.transfers[key] = transfer
            outgoing = dict(metadata)
            outgoing["filename"] = filename
            outgoing["from"] = client.username
            if code is not None:
                outgoing["code"] = code
            self._relay_file_frame(
                transfer, protocol.FILE_METADATA, {},
                json.dumps(outgoing, separators=(",", ":"), ensure_ascii=True).encode("utf-8"),
            )
            self._send(client, {
                "type": "transfer_status", "transfer_id": transfer_id,
                "text": "File transfer started.",
            })
        except (UnicodeDecodeError, json.JSONDecodeError, ValueError) as exc:
            self._send_error(client, str(exc))

    def _resolve_file_recipients(self, client, target, code):
        with self.lock:
            if target is not None:
                if not isinstance(target, str):
                    raise ValueError("Invalid file recipient.")
                recipient = self.clients.get(target)
                if recipient is None:
                    raise ValueError(target + " is not online.")
                if recipient.legacy:
                    raise ValueError("File transfers require an updated client.")
                return [recipient]
            if not isinstance(code, str):
                raise ValueError("Invalid group code.")
            group = self.groups.get(code.strip().upper())
            if group is None or client.username not in group["members"]:
                raise ValueError("You are not a member of that group.")
            recipients = [
                self.clients[name] for name in group["members"]
                if name != client.username and name in self.clients
            ]
            if any(recipient.legacy for recipient in recipients):
                raise ValueError("All group members need an updated client for files.")
            return recipients

    def _file_chunk(self, client, frame):
        transfer_id = frame.header.get("transfer_id")
        offset = frame.header.get("offset")
        if not isinstance(transfer_id, str) or not TRANSFER_ID_PATTERN.fullmatch(transfer_id):
            self._send_error(client, "Invalid file transfer identifier.")
            return
        if isinstance(offset, bool) or not isinstance(offset, int) or offset < 0:
            self._send_error(client, "Invalid file chunk offset.")
            return
        key = (client.username, transfer_id)
        with self.lock:
            transfer = self.transfers.get(key)
        if transfer is None:
            self._send_error(client, "Unknown file transfer.")
            return
        if isinstance(offset, bool) or offset != transfer.offset:
            self._abort_transfer(client, transfer, "Unexpected file chunk offset.")
            return
        if transfer.offset + len(frame.payload) > transfer.size:
            self._abort_transfer(client, transfer, "File data exceeded declared size.")
            return
        transfer.offset += len(frame.payload)
        transfer.digest.update(frame.payload)
        header = dict(frame.header)
        self._relay_file_frame(transfer, protocol.FILE_CHUNK, header, frame.payload)

    def _file_complete(self, client, frame):
        try:
            completion = json.loads(frame.payload.decode("utf-8"))
            if not isinstance(completion, dict):
                raise ValueError("File completion payload must be an object.")
            transfer_id = completion.get("transfer_id")
            if not isinstance(transfer_id, str):
                raise ValueError("Invalid file transfer identifier.")
            key = (client.username, transfer_id)
            with self.lock:
                transfer = self.transfers.get(key)
            if transfer is None:
                raise ValueError("Unknown file transfer.")
            if transfer.offset != transfer.size:
                self._abort_transfer(client, transfer, "File transfer ended early.")
                return
            expected_digest = completion.get("sha256")
            actual_digest = transfer.digest.hexdigest()
            if expected_digest is not None and expected_digest != actual_digest:
                self._abort_transfer(client, transfer, "File checksum validation failed.")
                return
            result = {
                "transfer_id": transfer.transfer_id,
                "size": transfer.size,
                "sha256": actual_digest,
                "filename": transfer.filename,
                "from": client.username,
            }
            payload = json.dumps(result, separators=(",", ":")).encode("utf-8")
            self._relay_file_frame(transfer, protocol.FILE_COMPLETE, {}, payload)
            with self.lock:
                self.transfers.pop(key, None)
            self._send(client, {
                "type": "transfer_status", "transfer_id": transfer_id,
                "text": "File transfer complete.",
            })
        except (UnicodeDecodeError, json.JSONDecodeError, AttributeError, ValueError) as exc:
            self._send_error(client, str(exc))

    def _cancel_file(self, client, message):
        transfer_id = message.get("transfer_id")
        if not isinstance(transfer_id, str):
            return
        key = (client.username, transfer_id)
        with self.lock:
            transfer = self.transfers.pop(key, None)
        if transfer is None:
            return
        notice = {
            "type": "transfer_failed",
            "transfer_id": transfer.transfer_id,
            "text": "The sender cancelled the file transfer.",
        }
        for recipient in self._active_file_recipients(transfer):
            try:
                self._send(recipient, notice)
            except OSError:
                self._close_client_socket(recipient)

    def _abort_transfer(self, client, transfer, reason):
        key = (client.username, transfer.transfer_id)
        with self.lock:
            self.transfers.pop(key, None)
        payload = {"type": "transfer_failed", "transfer_id": transfer.transfer_id,
                   "text": reason}
        for recipient in self._active_file_recipients(transfer):
            try:
                self._send(recipient, payload)
            except OSError:
                self._close_client_socket(recipient)
        self._send_error(client, reason)

    def _handle_client(self, client):
        try:
            first = client.sock.recv(1, socket.MSG_PEEK)
            if first == b"{":
                client.legacy = True
                self._handle_legacy_client(client)
                return
            while not self.stop_event.is_set():
                frame = protocol.recv_frame(client.sock)
                if frame.frame_type in (
                        protocol.CONTROL, protocol.ACTIVE_CLIENT_LIST,
                        protocol.GROUP_MESSAGE, protocol.PRIVATE_MESSAGE):
                    self._handle_control(client, protocol.decode_control(frame))
                elif frame.frame_type == protocol.FILE_METADATA:
                    if client.username is None:
                        self._send_error(client, "Please log in first.")
                    else:
                        self._file_metadata(client, frame)
                elif frame.frame_type == protocol.FILE_CHUNK:
                    if client.username is None:
                        self._send_error(client, "Please log in first.")
                    else:
                        self._file_chunk(client, frame)
                elif frame.frame_type == protocol.FILE_COMPLETE:
                    if client.username is None:
                        self._send_error(client, "Please log in first.")
                    else:
                        self._file_complete(client, frame)
                else:
                    self._send_error(client, "Unsupported TCP frame type.")
        except (OSError, EOFError) as exc:
            logger.info("Client %s disconnected: %s", client.address, exc)
        except protocol.ProtocolError as exc:
            logger.warning("Client %s sent an invalid frame: %s", client.address, exc)
        finally:
            self._disconnect(client)

    def _disconnect(self, client):
        username = client.username
        interrupted_transfers = []
        failed_deliveries = []
        with self.lock:
            if username is not None and self.clients.get(username) is client:
                del self.clients[username]
            for code, group in list(self.groups.items()):
                group["members"].discard(username)
                if not group["members"]:
                    del self.groups[code]
            for key, transfer in list(self.transfers.items()):
                if transfer.sender == username:
                    self.transfers.pop(key, None)
                    interrupted_transfers.append(transfer)
            for key, recipients in list(self.pending_acks.items()):
                if key[0] == username:
                    del self.pending_acks[key]
                else:
                    recipients.discard(username)
                    if not recipients:
                        sender = self.clients.get(key[0])
                        if sender is not None:
                            failed_deliveries.append((sender, key[1]))
                        del self.pending_acks[key]
        self._close_client_socket(client)
        for transfer in interrupted_transfers:
            for recipient in self._active_file_recipients(transfer):
                try:
                    self._send(recipient, {
                        "type": "transfer_failed",
                        "transfer_id": transfer.transfer_id,
                        "text": "The sender disconnected before the transfer completed.",
                    })
                except OSError:
                    self._close_client_socket(recipient)
        for sender, message_id in failed_deliveries:
            try:
                self._send(sender, {
                    "type": "delivery_failed",
                    "message_id": message_id,
                    "text": "The recipient disconnected before acknowledging delivery.",
                })
            except OSError:
                self._close_client_socket(sender)
        if username is not None:
            logger.info("User %s disconnected.", username)
            self._online_list()
        with self.lock:
            self.connections.discard(client)
            self.handler_threads.discard(threading.current_thread())


def main():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    server = ChatServer()
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nStopping chat server...")
    finally:
        server.close()


if __name__ == "__main__":
    main()
