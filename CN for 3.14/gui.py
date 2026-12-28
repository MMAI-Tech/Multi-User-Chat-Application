# gui.py
# This is the WINDOW client. Same job as client.py, but with a window:
# a chat box, a typing box, a Send button, a Send file button, and
# buttons for voice/video calls (including Accept and Reject).
#
# Run this INSTEAD of client.py (not both on the same computer).


import socket
import threading
import json
import queue
import base64
import os
import sys
import subprocess
from pathlib import Path
import tkinter as tk
from tkinter import filedialog
import time
import uuid

SERVER_PORT = 12345

# Fixed call ports (one call at a time in the demo).
VOICE_CALLER_PORT = 6001
VOICE_ANSWER_PORT = 6002
VIDEO_CALLER_PORT = 7001
VIDEO_ANSWER_PORT = 7002

# The background thread puts arriving messages in here; the window reads them.
incoming = queue.Queue()

current_code = None    # the group we are chatting in
incoming_call = None   # details of a call someone is making to us


def send(sock, message_dict):
    text = json.dumps(message_dict) + "\n"
    sock.sendall(text.encode("utf-8"))


def send_file(sock, path, code):
    with open(path, "rb") as f:
        raw_bytes = f.read()
    data = base64.b64encode(raw_bytes).decode("utf-8")
    message = {"type": "file", "filename": os.path.basename(path),
               "data": data, "code": code}
    send(sock, message)


def save_file(message):
    if not os.path.exists("downloads"):
        os.makedirs("downloads")
    raw_bytes = base64.b64decode(message["data"])
    path = os.path.join("downloads", message["filename"])
    with open(path, "wb") as f:
        f.write(raw_bytes)


def start_call(mode, my_port, other_ip, other_port):
    # Pick the right program and launch it.
    if mode == "video":
        script = "video_call.py"
    else:
        script = "call.py"
    script_path = Path(__file__).with_name(script)
    arguments = [sys.executable, str(script_path),
                 str(my_port), other_ip, str(other_port)]
    if os.name == "nt":
        subprocess.Popen(arguments, cwd=str(script_path.parent),
                         creationflags=subprocess.CREATE_NEW_CONSOLE)
    else:
        subprocess.Popen(arguments, cwd=str(script_path.parent))


def listen(sock):
    file = sock.makefile("r", encoding="utf-8")
    for line in file:
        line = line.strip()
        if line != "":
            incoming.put(json.loads(line))


def main():
    global current_code, incoming_call

    server_ip = input("Server IP: ")
    username = input("Your name: ")
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.connect((server_ip, SERVER_PORT))
    send(sock, {"type": "login", "username": username})

    pending_messages = {}

    thread = threading.Thread(target=listen, args=(sock,))
    thread.daemon = True
    thread.start()

    # ---- Build the window ----
    root = tk.Tk()
    root.title("Chat - " + username)

    chat = tk.Text(root, height=18, width=55, state="disabled")
    chat.pack()

    entry = tk.Entry(root, width=55)
    entry.pack()

    def show(text):
        chat.config(state="normal")
        chat.insert("end", text + "\n")
        chat.config(state="disabled")
        chat.see("end")

    def on_send(event=None):
        global current_code
        text = entry.get()
        entry.delete(0, "end")
        if text.startswith("/create "):
            send(sock, {"type": "create", "name": text[len("/create "):]})
        elif text.startswith("/join "):
            current_code = text[len("/join "):]
            send(sock, {"type": "join", "code": current_code})
        elif text.startswith("/msg "):
            parts = text.split(" ", 2)
            if len(parts) == 3:
                current_code = parts[1]
                message_id = str(uuid.uuid4())
                pending_messages[message_id] = time.pref.counter()
                send(sock, {"type": "msg", "code": parts[1], "text": parts[2],"message_id": message_id})
        elif text.startswith("/pm "):
            parts = text.split(" ", 2)
            if len(parts) == 3:

                message_id = str(uuid.uuid4())
                pending_messages[message_id] = time.perf_counter()
                send(sock, {"type": "private", "to": parts[1], "text": parts[2],"message_id": message_id})

    entry.bind("<Return>", on_send)

    # ---- Send file button ----
    def on_send_file():
        path = filedialog.askopenfilename()
        if path == "":
            return
        if current_code is None:
            show("* Join or create a group before sending a file")
            return
        send_file(sock, path, current_code)
        show("* You sent " + os.path.basename(path))

    tk.Button(root, text="Send file", command=on_send_file).pack()

    # ---- Call row: type a username, then click Voice or Video ----
    call_row = tk.Frame(root)
    call_row.pack(pady=4)
    tk.Label(call_row, text="Call user:").pack(side="left")
    call_entry = tk.Entry(call_row, width=14)
    call_entry.pack(side="left")

    def on_voice():
        who = call_entry.get()
        if who == "":
            show("* Type a username to call")
            return
        send(sock, {"type": "call", "to": who,
                    "port": VOICE_CALLER_PORT, "mode": "voice"})
        show("* Voice calling " + who + "...")

    def on_video():
        who = call_entry.get()
        if who == "":
            show("* Type a username to call")
            return
        send(sock, {"type": "call", "to": who,
                    "port": VIDEO_CALLER_PORT, "mode": "video"})
        show("* Video calling " + who + "...")

    tk.Button(call_row, text="Voice", command=on_voice).pack(side="left")
    tk.Button(call_row, text="Video", command=on_video).pack(side="left")

    # ---- Accept / Reject row (for a call coming IN to us) ----
    answer_row = tk.Frame(root)
    answer_row.pack(pady=4)

    def on_accept():
        global incoming_call
        if incoming_call is None:
            show("* No one is calling you right now.")
            return
        if incoming_call["mode"] == "video":
            my_port = VIDEO_ANSWER_PORT
        else:
            my_port = VOICE_ANSWER_PORT
        send(sock, {"type": "accept", "to": incoming_call["from"],
                    "port": my_port, "mode": incoming_call["mode"]})
        start_call(incoming_call["mode"], my_port,
                   incoming_call["ip"], incoming_call["port"])
        incoming_call = None

    def on_reject():
        global incoming_call
        if incoming_call is None:
            show("* No one is calling you right now.")
            return
        send(sock, {"type": "reject", "to": incoming_call["from"]})
        show("* You rejected the call.")
        incoming_call = None

    tk.Button(answer_row, text="Accept call", command=on_accept).pack(side="left")
    tk.Button(answer_row, text="Reject call", command=on_reject).pack(side="left")

    # ---- Check the box every 100 ms and show new messages ----
    def check_box():
        global current_code, incoming_call
        while not incoming.empty():
            message = incoming.get()
            kind = message.get("type")

            if kind == "msg":
                show("[" + message["code"] + "] " + message["from"] + ": " + message["text"])
                send(sock,{
                    "type": "ack",
                    "to": message["message_id"],
                    "message_id": message["message_id"]
                })
            elif kind == "private":
                show("(private) " + message["from"] + ": " + message["text"])
                send(sock,{
                    "type": "ack",
                    "to": message["from"],
                    "message_id": message["message_id"]
                })

            elif kind == "ack":
                message_id = message["message_id"]

                if message_id in pending_messages:
                    start_time = pending_messages.pop(message_id)
                    rtt = (time.perf_counter() - start_time)* 1000
                    show("* RTT: "+ format(rtt, ".2f")+ "ms")
            elif kind == "system":
                show("* " + message["text"])
            elif kind == "created":
                current_code = message["code"]
                show("* Group '" + message["name"] + "' code: " + message["code"])
            elif kind == "users":
                show("Online: " + ", ".join(message["list"]))
            elif kind == "file":
                save_file(message)
                show("* " + message["from"] + " sent " + message["filename"] +
                     " -> downloads/")
            elif kind == "incoming_call":
                incoming_call = message
                show("* " + message["from"] + " is " + message["mode"] +
                     " calling. Click Accept call or Reject call.")
            elif kind == "call_accepted":
                show("* " + message["from"] + " accepted your call.")
                if message["mode"] == "video":
                    start_call("video", VIDEO_CALLER_PORT, message["ip"], message["port"])
                else:
                    start_call("voice", VOICE_CALLER_PORT, message["ip"], message["port"])
            elif kind == "call_rejected":
                show("* " + message["from"] + " rejected your call.")

        root.after(100, check_box)

    root.after(100, check_box)
    root.mainloop()


if __name__ == "__main__":
    main()
