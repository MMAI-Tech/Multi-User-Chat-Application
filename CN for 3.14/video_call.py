"""Direct UDP video-call runner."""

import json
import queue
import socket
import sys
import threading
import time

from server import MAX_MEDIA_DATAGRAM, PerformanceTelemetry, TELEMETRY_CSV, protocol


CAM_WIDTH = 320
CAM_HEIGHT = 240
JPEG_QUALITY = 50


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
    print("Video UDP loss: {} · out of order: {} · application throughput: {}".format(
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


def video_call(my_port, other_ip, other_port):
    try:
        import cv2
        import numpy as np
    except ImportError as exc:
        raise RuntimeError("Video calls require opencv-python and numpy.") from exc

    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    stop_event = threading.Event()
    errors = queue.Queue()
    metrics = PerformanceTelemetry("video-udp", number_of_clients=2)
    camera = None
    sender = None
    try:
        sock.bind(("0.0.0.0", my_port))
        sock.settimeout(0.25)
        try:
            camera = cv2.VideoCapture(0)
        except cv2.error as exc:
            raise RuntimeError("Could not initialize the camera: " + str(exc)) from exc
        if not camera.isOpened():
            raise RuntimeError("No accessible camera was found.")
        print("MEDIA_READY", flush=True)

        def send_video():
            sequence = 0
            while not stop_event.is_set():
                try:
                    ok, frame = camera.read()
                    if not ok:
                        time.sleep(0.05)
                        continue
                    frame = cv2.resize(frame, (CAM_WIDTH, CAM_HEIGHT))
                    ok, encoded = cv2.imencode(
                        ".jpg", frame,
                        [cv2.IMWRITE_JPEG_QUALITY, JPEG_QUALITY],
                    )
                    if not ok:
                        continue
                    payload = encoded.tobytes()
                    sock.sendto(
                        protocol.encode_media_packet(
                            protocol.VIDEO_STREAM, sequence, payload,
                        ),
                        (other_ip, other_port),
                    )
                    metrics.record_payload(len(payload))
                    sequence = (sequence + 1) & 0xFFFFFFFF
                except ConnectionResetError:
                    # Windows can surface ICMP port-unreachable on a later UDP send.
                    continue
                except (OSError, RuntimeError, protocol.ProtocolError, cv2.error) as exc:
                    if not stop_event.is_set():
                        errors.put(exc)
                        stop_event.set()
                    return

        sender = threading.Thread(target=send_video, daemon=True)
        sender.start()
        threading.Thread(
            target=_watch_for_stop, args=(stop_event,), daemon=True,
        ).start()
        print("Video UDP call connected. Press q in the video window or Enter to hang up.")
        while not stop_event.is_set():
            try:
                datagram, _ = sock.recvfrom(MAX_MEDIA_DATAGRAM)
            except socket.timeout:
                datagram = None
            except ConnectionResetError:
                # UDP remains usable after Windows reports an ICMP port-unreachable.
                continue
            except OSError as exc:
                if not stop_event.is_set():
                    errors.put(exc)
                break
            if datagram is not None:
                try:
                    media_type, sequence, _, payload = protocol.decode_media_packet(datagram)
                except protocol.ProtocolError:
                    continue
                if media_type == protocol.VIDEO_STREAM:
                    metrics.packet_loss.observe(sequence)
                    try:
                        picture = cv2.imdecode(
                            np.frombuffer(payload, dtype=np.uint8), cv2.IMREAD_COLOR,
                        )
                        if picture is not None:
                            cv2.imshow("Video call - press q to quit", picture)
                    except cv2.error as exc:
                        errors.put(exc)
                        break
            try:
                if cv2.waitKey(1) & 0xFF == ord("q"):
                    stop_event.set()
            except cv2.error as exc:
                errors.put(exc)
                break
        if sender is not None:
            sender.join(timeout=1)
        if not errors.empty():
            raise RuntimeError("Video stream stopped: " + str(errors.get()))
    finally:
        stop_event.set()
        if sender is not None and sender.is_alive():
            sender.join(timeout=1)
        if camera is not None:
            try:
                camera.release()
            except cv2.error:
                pass
        try:
            cv2.destroyAllWindows()
        except cv2.error:
            pass
        sock.close()
        _report_metrics(metrics)


def main():
    if len(sys.argv) == 4:
        my_port, other_ip, other_port = int(sys.argv[1]), sys.argv[2], int(sys.argv[3])
    else:
        my_port = int(input("My port (default 7001): ") or 7001)
        other_ip = input("Other person's IP: ")
        other_port = int(input("Other person's port: "))
    try:
        video_call(my_port, other_ip, other_port)
    except (OSError, RuntimeError, ValueError) as exc:
        print("CALL_ERROR Video call error: {}".format(exc), flush=True)
        raise SystemExit(1)


if __name__ == "__main__":
    main()
