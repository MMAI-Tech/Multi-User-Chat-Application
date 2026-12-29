# client.py
# This is the CONSOLE client. Each person runs this to chat.
# It connects to the server, lets you type messages and commands,
# and shows the messages that arrive.
#
# It can also START A CALL with a command, using the server as a
# matchmaker. call.py and video_call.py run the selected media mode.
#


import socket
import threading
import os
import sys
import subprocess   # lets us start the media program separately
from pathlib import Path
import time
import uuid
from server import (
    FileReceiver,
    PerformanceTelemetry,
    SERVER_PORT,
    TELEMETRY_CSV,
    build_media_command,
    protocol,
    send_file as stream_file,
)

# Fixed ports, to keep things simple (one call at a time in the demo).
# Voice uses 6001/6002, video uses 7001/7002.
VOICE_CALLER_PORT = 6001
VOICE_ANSWER_PORT = 6002
VIDEO_CALLER_PORT = 7001
VIDEO_ANSWER_PORT = 7002

# When someone calls us, we remember their details here so /accept can use them.
incoming_call = None   # becomes {"from":..., "ip":..., "port":..., "mode":...}
active_call_process = None
active_call_peer = None
call_process_lock = threading.Lock()
send_lock = threading.Lock()
pending_lock = threading.Lock()
session_telemetry = PerformanceTelemetry("console-chat")


def send(sock, message_dict):
    with send_lock:
        protocol.send_control(sock, message_dict)


# ---- File sharing (Member 3) ----
def send_file(sock, path, code=None, to=None):
    if to is not None:
        destination = {"to": to}
    else:
        destination = {"code": code}
    result = stream_file(sock, path, send_lock, destination)
    session_telemetry.record_payload(
        result["size"], duration_seconds=result["elapsed_seconds"],
    )
    print("* Sent {} ({} bytes, {:.2f} kbps)".format(
        result["filename"], result["size"],
        result["size"] * 8 / 1000 / result["elapsed_seconds"]
        if result["elapsed_seconds"] > 0 else 0,
    ))


# ---- Calling (Member 4) ----
def start_call(sock, mode, my_port, other_ip, other_port, peer):
    global active_call_process, active_call_peer
    arguments = build_media_command(mode, my_port, other_ip, other_port)
    script_path = Path(arguments[1])
    if os.name == "nt":
        # On Windows, open the call in its own window so you can keep chatting.
        process = subprocess.Popen(arguments, cwd=str(script_path.parent),
                                   creationflags=subprocess.CREATE_NEW_CONSOLE)
    else:
        process = subprocess.Popen(arguments, cwd=str(script_path.parent))

    with call_process_lock:
        active_call_process = process
        active_call_peer = peer

    def watch_process():
        global active_call_process, active_call_peer
        process.wait()
        with call_process_lock:
            was_current = active_call_process is process
            current_peer = active_call_peer if was_current else None
            if was_current:
                active_call_process = None
                active_call_peer = None
        if was_current and current_peer:
            try:
                send(sock, {"type": "hangup", "to": current_peer})
            except OSError:
                pass

    threading.Thread(target=watch_process, daemon=True).start()
    print("* " + mode + " call started (a call window opened).")


def stop_call_process(sock=None, notify_peer=False):
    global active_call_process, active_call_peer
    with call_process_lock:
        process = active_call_process
        peer = active_call_peer
        active_call_process = None
        active_call_peer = None

    if notify_peer and sock is not None and peer:
        try:
            send(sock, {"type": "hangup", "to": peer})
        except OSError:
            pass
    if process is not None and process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=2)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


def receive_loop(sock, username, login_done, login_status,pending_messages):
    global incoming_call
    receiver = FileReceiver()
    try:
        while True:
            frame = protocol.recv_frame(sock)
            if frame.frame_type == protocol.FILE_METADATA:
                details = receiver.start(frame)
                print("* {} is sending {} ({} bytes)".format(
                    details["from"], details["filename"], details["size"],
                ))
                continue
            if frame.frame_type == protocol.FILE_CHUNK:
                received, total = receiver.add_chunk(frame)
                if total and (received == total or received % (4 * 1024 * 1024) <
                              protocol.MAX_FILE_CHUNK_BYTES):
                    print("* Receiving file: {} / {} bytes".format(received, total))
                continue
            if frame.frame_type == protocol.FILE_COMPLETE:
                completed = receiver.complete(frame)
                print("* {} sent {} -> saved to {}".format(
                    completed["from"], completed["filename"], completed["path"],
                ))
                continue
            if frame.frame_type not in (
                    protocol.CONTROL, protocol.ACTIVE_CLIENT_LIST,
                    protocol.GROUP_MESSAGE, protocol.PRIVATE_MESSAGE):
                raise protocol.ProtocolError("Unsupported server frame type.")
            message = protocol.decode_control(frame)
            kind = message.get("type")

            if kind == "msg":
                print("[{}] {}: {}".format(
                    message["code"], message["from"], message["text"],
                ))
                send(sock, {
                    "type": "ack", "to": message["from"],
                    "message_id": message["message_id"],
                })
            elif kind == "private":
                print("(private) {}: {}".format(message["from"], message["text"]))
                send(sock, {
                    "type": "ack", "to": message["from"],
                    "message_id": message["message_id"],
                })
            elif kind == "ack":
                message_id = message["message_id"]
                with pending_lock:
                    pending = pending_messages.pop(message_id, None)
                if pending is not None:
                    start_time, payload_bytes = pending
                    rtt = (time.perf_counter() - start_time) * 1000
                    session_telemetry.record_rtt(rtt)
                    session_telemetry.record_payload(
                        payload_bytes, duration_seconds=rtt / 1000,
                    )
                    print("* RTT: {:.2f} ms".format(rtt))
            elif kind == "delivery_failed":
                with pending_lock:
                    pending_messages.pop(message.get("message_id"), None)
                print("* Message not delivered: " + message.get("text", "unknown error"))
            elif kind == "users":
                print("Online: " + ", ".join(message["list"]))
                session_telemetry.number_of_clients = len(message["list"])
            elif kind == "system":
                print("* " + message["text"])
                if not login_done.is_set() and message["text"] == "Welcome " + username + "!":
                    login_status["accepted"] = True
                    login_done.set()
            elif kind == "login_failed":
                print("* Error: " + message["text"])
                login_status["accepted"] = False
                login_done.set()
                return
            elif kind == "created":
                print("* Group '{}' created. Share this code: {}".format(
                    message["name"], message["code"],
                ))
            elif kind == "joined":
                print("* Joined {} ({})".format(message["name"], message["code"]))
            elif kind == "left":
                print("* Left group " + message["code"])
            elif kind == "transfer_status":
                print("* " + message.get("text", "File transfer updated."))
            elif kind == "transfer_failed":
                receiver.abort(message.get("transfer_id"))
                print("* File transfer failed: " + message.get("text", "unknown error"))
            elif kind == "incoming_call":
                incoming_call = message
                print("* {} is {} calling you. Type /accept to answer or /reject to decline.".format(
                    message["from"], message["mode"],
                ))
            elif kind == "call_accepted":
                print("* " + message["from"] + " accepted your call.")
                if message["mode"] == "video":
                    start_call(sock, "video", VIDEO_CALLER_PORT, message["ip"],
                               message["port"], message["from"])
                else:
                    start_call(sock, "voice", VOICE_CALLER_PORT, message["ip"],
                               message["port"], message["from"])
            elif kind == "call_rejected":
                print("* " + message["from"] + " rejected your call.")
            elif kind == "call_ended":
                print("* " + message["from"] + " ended the call.")
                stop_call_process(notify_peer=False)
    except (OSError, EOFError, protocol.ProtocolError) as exc:
        if not login_done.is_set():
            login_status["accepted"] = False
            login_done.set()
        print("* Server connection closed: " + str(exc))
    finally:
        receiver.close()


def main():
    global incoming_call

    server_ip = input("Server IP: ")
    username = input("Your name: ")

    sock = socket.create_connection((server_ip, SERVER_PORT), timeout=7)
    sock.settimeout(None)
    send(sock, {"type": "login", "username": username})

    login_done = threading.Event()
    login_status = {"accepted": False}

    pending_messages = {}
    thread = threading.Thread(target=receive_loop,
                               args=(sock, username, login_done, login_status, pending_messages))
    thread.daemon = True
    thread.start()

    login_done.wait()
    if not login_status["accepted"]:
        sock.close()
        return

    print("Commands:")
    print("  /create NAME        make a group")
    print("  /join CODE          join a group")
    print("  /leave CODE         leave a group")
    print("  /msg CODE text      send to a group")
    print("  /pm USER text       private message")
    print("  /file CODE path     send a file to a group")
    print("  /pf USER path       send a file privately")
    print("  /call USER          start a VOICE call")
    print("  /video USER         start a VIDEO call")
    print("  /accept             answer a call")
    print("  /reject             decline a call")
    print("  /quit               exit")

    while True:
        text = input()

        if text == "/quit":
            break

        elif text.startswith("/create "):
            send(sock, {"type": "create", "name": text[len("/create "):]})

        elif text.startswith("/join "):
            send(sock, {"type": "join", "code": text[len("/join "):]})

        elif text.startswith("/leave "):
            send(sock, {"type": "leave", "code": text[len("/leave "):]})

        elif text.startswith("/msg "):
            parts = text.split(" ", 2)
            if len(parts) == 3:
                message_id = str(uuid.uuid4())
                with pending_lock:
                    pending_messages[message_id] = (
                        time.perf_counter(), len(parts[2].encode("utf-8")),
                    )
                send(sock, {"type": "msg", "code": parts[1], "text": parts[2],
                            "message_id": message_id})
            else:
                print("Use: /msg CODE your message")

        elif text.startswith("/pm "):
            parts = text.split(" ", 2)
            if len(parts) == 3:
                message_id = str(uuid.uuid4())
                with pending_lock:
                    pending_messages[message_id] = (
                        time.perf_counter(), len(parts[2].encode("utf-8")),
                    )
                send(sock, {"type": "private", "to": parts[1], "text": parts[2],"message_id": message_id})
            else:
                print("Use: /pm USERNAME your message")

        elif text.startswith("/file "):
            parts = text.split(" ", 2)
            if len(parts) == 3:
                try:
                    send_file(sock, parts[2], code=parts[1])
                except (OSError, ValueError) as exc:
                    print("* Could not send file: " + str(exc))
            else:
                print("Use: /file CODE path/to/file")

        elif text.startswith("/pf "):
            parts = text.split(" ", 2)
            if len(parts) == 3:
                try:
                    send_file(sock, parts[2], to=parts[1])
                except (OSError, ValueError) as exc:
                    print("* Could not send file: " + str(exc))
            else:
                print("Use: /pf USERNAME path/to/file")

        # ---- Start a VOICE call ----
        elif text.startswith("/call "):
            who = text[len("/call "):]
            send(sock, {"type": "call", "to": who,
                        "port": VOICE_CALLER_PORT, "mode": "voice"})
            print("* Voice calling " + who + "... waiting for them to accept.")

        # ---- Start a VIDEO call ----
        elif text.startswith("/video "):
            who = text[len("/video "):]
            send(sock, {"type": "call", "to": who,
                        "port": VIDEO_CALLER_PORT, "mode": "video"})
            print("* Video calling " + who + "... waiting for them to accept.")

        # ---- Answer a call ----
        elif text == "/accept":
            if incoming_call is None:
                print("* No one is calling you right now.")
            else:
                if incoming_call["mode"] == "video":
                    my_port = VIDEO_ANSWER_PORT
                else:
                    my_port = VOICE_ANSWER_PORT
                # Tell the caller our port (through the server).
                send(sock, {"type": "accept",
                            "to": incoming_call["from"],
                            "port": my_port,
                            "mode": incoming_call["mode"]})
                # Start the call with the caller's IP and port.
                start_call(sock, incoming_call["mode"], my_port,
                           incoming_call["ip"], incoming_call["port"],
                           incoming_call["from"])
                incoming_call = None

        # ---- Decline a call ----
        elif text == "/reject":
            if incoming_call is None:
                print("* No one is calling you right now.")
            else:
                send(sock, {"type": "reject", "to": incoming_call["from"]})
                print("* You rejected the call.")
                incoming_call = None

        else:
            print("Unknown command.")

    stop_call_process(sock, notify_peer=True)
    sock.close()
    session_telemetry.save_csv(TELEMETRY_CSV)


if __name__ == "__main__":
    main()
