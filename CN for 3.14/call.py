"""Direct UDP voice-call runner."""

import json
import queue
import socket
import sys
import threading

from server import MAX_MEDIA_DATAGRAM, PerformanceTelemetry, TELEMETRY_CSV, protocol


VOICE_CHUNK = 1024
VOICE_CHANNELS = 1
VOICE_RATE = 44100


def _watch_for_stop(stop_event):
    try:
        command = input()
    except (EOFError, OSError):
        command = ""
    if command.strip().lower() in ("", "q", "quit", "stop"):
        stop_event.set()


def _report_metrics(metrics):
    loss = metrics.packet_loss.loss_percent
    if loss is not None:
        metrics.set_udp_packet_loss(loss)
    metrics.save_csv(TELEMETRY_CSV)
    snapshot = metrics.snapshot()
    print("Voice UDP loss: {} · out of order: {} · application throughput: {}".format(
        "{:.2f}%".format(snapshot["udp_packet_loss_percent"])
        if snapshot["udp_packet_loss_percent"] is not None else "n/a",
        metrics.packet_loss.out_of_order,
        "{:.2f} kbps".format(snapshot["throughput_kbps"])
        if snapshot["throughput_kbps"] is not None else "n/a",
    ))
    print("NETPULSE_METRICS " + json.dumps({
        "udp_packet_loss_percent": snapshot["udp_packet_loss_percent"],
        "throughput_kbps": snapshot["throughput_kbps"],
        "payload_bytes": snapshot["payload_bytes"],
        "elapsed_seconds": snapshot["elapsed_seconds"],
    }), flush=True)


def voice_call(my_port, other_ip, other_port):
    try:
        import sounddevice as sd
    except ImportError as exc:
        raise RuntimeError(
            "Voice calls require sounddevice. Install requirements.txt.",
        ) from exc

    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    stop_event = threading.Event()
    errors = queue.Queue()
    metrics = PerformanceTelemetry("voice-udp", number_of_clients=2)
    input_stream = None
    output_stream = None
    try:
        sock.bind(("0.0.0.0", my_port))
        sock.settimeout(0.5)
        input_stream = sd.RawInputStream(
            samplerate=VOICE_RATE, blocksize=VOICE_CHUNK,
            channels=VOICE_CHANNELS, dtype="int16",
        )
        output_stream = sd.RawOutputStream(
            samplerate=VOICE_RATE, blocksize=VOICE_CHUNK,
            channels=VOICE_CHANNELS, dtype="int16",
        )
        input_stream.start()
        output_stream.start()
        print("MEDIA_READY", flush=True)

        def send_audio():
            sequence = 0
            while not stop_event.is_set():
                try:
                    data, _ = input_stream.read(VOICE_CHUNK)
                    payload = bytes(data)
                    if len(payload) > 4 * 1024:
                        raise ValueError("Captured voice packet exceeds the UDP limit.")
                    sock.sendto(
                        protocol.encode_media_packet(
                            protocol.VOICE_STREAM, sequence, payload,
                        ),
                        (other_ip, other_port),
                    )
                    metrics.record_payload(len(payload))
                    sequence = (sequence + 1) & 0xFFFFFFFF
                except ConnectionResetError:
                    continue
                except (OSError, sd.PortAudioError, ValueError) as exc:
                    if not stop_event.is_set():
                        errors.put(exc)
                        stop_event.set()
                    return

        def receive_audio():
            while not stop_event.is_set():
                try:
                    datagram, _ = sock.recvfrom(MAX_MEDIA_DATAGRAM)
                    media_type, sequence, _, payload = protocol.decode_media_packet(datagram)
                    if media_type != protocol.VOICE_STREAM:
                        continue
                    metrics.packet_loss.observe(sequence)
                    if payload:
                        output_stream.write(payload)
                except socket.timeout:
                    continue
                except ConnectionResetError:
                    # A dropped early UDP packet can surface as WSAECONNRESET on Windows.
                    continue
                except (OSError, protocol.ProtocolError, sd.PortAudioError) as exc:
                    if not stop_event.is_set():
                        errors.put(exc)
                        stop_event.set()
                    return

        sender = threading.Thread(target=send_audio, daemon=True)
        receiver = threading.Thread(target=receive_audio, daemon=True)
        sender.start()
        receiver.start()
        threading.Thread(
            target=_watch_for_stop, args=(stop_event,), daemon=True,
        ).start()
        print("Voice UDP call connected. Press Enter to hang up.")
        while not stop_event.wait(0.1):
            pass
        sender.join(timeout=1)
        receiver.join(timeout=1)
        if not errors.empty():
            raise RuntimeError("Voice stream stopped: " + str(errors.get()))
    except sd.PortAudioError as exc:
        raise RuntimeError("Audio device error: " + str(exc)) from exc
    finally:
        stop_event.set()
        for stream in (input_stream, output_stream):
            if stream is not None:
                try:
                    stream.stop()
                    stream.close()
                except (OSError, sd.PortAudioError):
                    pass
        sock.close()
        _report_metrics(metrics)


def main():
    if len(sys.argv) == 4:
        my_port, other_ip, other_port = int(sys.argv[1]), sys.argv[2], int(sys.argv[3])
    else:
        my_port = int(input("My port (default 6001): ") or 6001)
        other_ip = input("Other person's IP: ")
        other_port = int(input("Other person's port: "))
    try:
        voice_call(my_port, other_ip, other_port)
    except (OSError, RuntimeError, ValueError) as exc:
        print("CALL_ERROR Voice call error: {}".format(exc), flush=True)
        raise SystemExit(1)


if __name__ == "__main__":
    main()
