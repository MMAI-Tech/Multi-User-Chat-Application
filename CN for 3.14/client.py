# client.py
# This is the CONSOLE client. Each person runs this to chat.
# It connects to the server, lets you type messages and commands,
# and shows the messages that arrive.
#
# It can also START A CALL with a command, using the server as a
# matchmaker. The audio runs in call.py and the video in video_call.py;
# this file launches the right one automatically with the correct IP/port.
#


import socket
import threading
import json
import base64
import os
import sys
import subprocess   # lets us start call.py / video_call.py as separate programs
from pathlib import Path
import time
import uuid

SERVER_PORT = 12345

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


def send(sock, message_dict):
    text = json.dumps(message_dict) + "\n"
    with send_lock:
        sock.sendall(text.encode("utf-8"))


# ---- File sharing (Member 3) ----
def send_file(sock, path, code=None, to=None):
    with open(path, "rb") as f:
        raw_bytes = f.read()
    data = base64.b64encode(raw_bytes).decode("utf-8")
    message = {"type": "file", "filename": os.path.basename(path), "data": data}
    if to is not None:
        message["to"] = to
    else:
        message["code"] = code
    send(sock, message)
    print("* Sent " + message["filename"])


def save_file(message):
    if not os.path.exists("downloads"):
        os.makedirs("downloads")
    raw_bytes = base64.b64decode(message["data"])
    path = os.path.join("downloads", message["filename"])
    with open(path, "wb") as f:
        f.write(raw_bytes)
    print("* " + message["from"] + " sent " + message["filename"] +
          " -> saved in downloads/")


# ---- Calling (Member 4) ----
def start_call(sock, mode, my_port, other_ip, other_port, peer):
    global active_call_process, active_call_peer
    # Pick the right program: call.py for voice, video_call.py for video.
    if mode == "video":
        script = "video_call.py"
    else:
        script = "call.py"

    script_path = Path(__file__).with_name(script)
    arguments = [sys.executable, str(script_path),
                 str(my_port), other_ip, str(other_port)]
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
    file = sock.makefile("r", encoding="utf-8")
    for line in file:
        line = line.strip()
        if line == "":
            continue
        message = json.loads(line)
        kind = message.get("type")

        if kind == "msg":
            print("[" + message["code"] + "] " + message["from"] + ": " + message["text"])
            send(sock, {
                "type": "ack",
                "to" : message["from"],
                "message_id": message["message_id"]
            })
        elif kind == "private":
            print("(private) " + message["from"] + ": " + message["text"])
            send(sock, {
                "type": "ack",
                "to": message["from"],
                "message_id": message["message_id"] 
            })

        elif kind == "ack":
            message_id = message["message_id"]

            if message_id in pending_messages:
                start_time = pending_messages.pop(message_id)
                rtt = (time.perf_counter() - start_time)* 1000
                print("* RTT: " + format(rtt, ".2f")+ "ms")

        elif kind == "users":
            print("Online: " + ", ".join(message["list"]))
        elif kind == "system":
            print("* " + message["text"])
            if not login_done.is_set() and message["text"] == "Welcome " + username + "!":
                login_status["accepted"] = True
                login_done.set()
        elif kind == "created":
            print("* Group '" + message["name"] + "' created. Share this code: " +
                  message["code"])
        elif kind == "file":
            save_file(message)
        elif kind == "login_failed":
            print("* Error: " + message["text"])
            login_status["accepted"] = False
            login_done.set()
            return

        # Someone is calling us. Remember their details and tell the user.
        elif kind == "incoming_call":
            incoming_call = message
            print("* " + message["from"] + " is " + message["mode"] +
                  " calling you. Type /accept to answer or /reject to decline.")

        # The person we called said yes. Start the call with their IP and port.
        elif kind == "call_accepted":
            print("* " + message["from"] + " accepted your call.")
            if message["mode"] == "video":
                start_call(sock, "video", VIDEO_CALLER_PORT, message["ip"],
                           message["port"], message["from"])
            else:
                start_call(sock, "voice", VOICE_CALLER_PORT, message["ip"],
                           message["port"], message["from"])

        # The person we called said no.
        elif kind == "call_rejected":
            print("* " + message["from"] + " rejected your call.")
        elif kind == "call_ended":
            print("* " + message["from"] + " ended the call.")
            stop_call_process(notify_peer=False)


def main():
    global incoming_call

    server_ip = input("Server IP: ")
    username = input("Your name: ")

    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.connect((server_ip, SERVER_PORT))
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
                pending_messages[message_id] = time.perf_counter()
                send(sock, {"type": "msg", "code": parts[1], "text": parts[2],
                            "message_id": message_id})
            else:
                print("Use: /msg CODE your message")

        elif text.startswith("/pm "):
            parts = text.split(" ", 2)
            if len(parts) == 3:
                message_id = str(uuid.uuid4())
                pending_messages[message_id] = time.perf_counter()
                send(sock, {"type": "private", "to": parts[1], "text": parts[2],"message_id": message_id})
            else:
                print("Use: /pm USERNAME your message")

        elif text.startswith("/file "):
            parts = text.split(" ", 2)
            if len(parts) == 3:
                send_file(sock, parts[2], code=parts[1])
            else:
                print("Use: /file CODE path/to/file")

        elif text.startswith("/pf "):
            parts = text.split(" ", 2)
            if len(parts) == 3:
                send_file(sock, parts[2], to=parts[1])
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


if __name__ == "__main__":
    main()
