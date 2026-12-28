# server.py
# This is the SERVER. Run this first, on one computer.
# It waits for clients to connect, keeps a list of who is online,
# stores the groups and their codes, passes every message to the
# right person or group, AND acts as the "matchmaker" for calls.
#
# For a call, the server only introduces the two people (it tells
# each one the other's IP and port). The actual voice/video then
# flows directly between the two laptops, not through the server.
#


import socket
import threading
import json
import random
import string
import time

HOST = "0.0.0.0"
PORT = 12345


# ---- Shared information (used by every client's thread) ----
lock = threading.Lock()
clients = {}       # username  ->  that user's socket
addresses = {}     # username  ->  that user's IP address (needed for calls)
groups = {}        # code  ->  {"name": group name, "members": set of usernames}


def send(sock, message_dict):
    text = json.dumps(message_dict) + "\n"
    sock.sendall(text.encode("utf-8"))


def make_code():
    letters_and_digits = string.ascii_uppercase + string.digits
    code = ""
    for i in range(6):
        code = code + random.choice(letters_and_digits)
    return code


def send_online_list():
    with lock:
        names = list(clients.keys())
        sockets = list(clients.values())
    for s in sockets:
        try:
            send(s, {"type": "users", "list": names})
        except OSError:
            pass


def send_to_group(code, message_dict):
    with lock:
        group = groups.get(code)
        if group is None:
            return
        member_sockets = []
        for username in group["members"]:
            if username in clients:
                member_sockets.append(clients[username])
    for s in member_sockets:
        try:
            send(s, message_dict)
        except OSError:
            pass


def handle_client(sock):
    username = None
    client_ip = sock.getpeername()[0]     # this client's IP address
    file = sock.makefile("r", encoding="utf-8")

    try:
        for line in file:
            line = line.strip()
            if line == "":
                continue
            message = json.loads(line)
            kind = message.get("type")

            # ---- Login: remember this user and their IP ----
            if kind == "login":
                raw_username = message.get("username")
                wanted = raw_username.strip() if isinstance(raw_username, str) else ""

                if wanted == "":
                    send(sock, {"type": "login_failed",
                                "text": "Name cannot be empty. Try another."})
                    continue

                # Check and register while holding the same lock. Otherwise,
                # two clients using the same name can both pass the check.
                with lock:
                    if username is not None:
                        login_error = "You are already logged in."
                    elif wanted in clients:
                        login_error = "That name is taken. Try another."
                    else:
                        username = wanted
                        clients[username] = sock
                        addresses[username] = client_ip
                        login_error = None

                if login_error is not None:
                    send(sock, {"type": "login_failed", "text": login_error})
                    continue

                send(sock, {"type": "system", "text": "Welcome " + username + "!"})
                send_online_list()

            # ---- Create a new group ----
            elif kind == "create":
                code = make_code()
                with lock:
                    groups[code] = {"name": message["name"], "members": {username}}
                send(sock, {"type": "created", "code": code, "name": message["name"]})

            # ---- Join a group using its code ----
            elif kind == "join":
                code = message["code"]
                with lock:
                    group = groups.get(code)
                    if group is not None:
                        group["members"].add(username)
                if group is not None:
                    send_to_group(code, {"type": "system",
                                         "text": username + " joined " + group["name"]})
                    send(sock, {"type": "joined", "code": code, "name": group["name"]})
                else:
                    send(sock, {"type": "system", "text": "Invalid group code"})

            # ---- Leave a group ----
            elif kind == "leave":
                code = message["code"]
                with lock:
                    group = groups.get(code)
                    if group is not None and username in group["members"]:
                        group["members"].discard(username)
                if group is not None:
                    send_to_group(code, {"type": "system",
                                         "text": username + " left " + group["name"]})

            # ---- Group message ----
            elif kind == "msg":
                 code = message["code"]
                 with lock:
                     group = groups.get(code)
                     is_member = group is not None and username in group["members"]
                 if is_member:
                     send_to_group(code, {"type": "msg", "code": code,
                                          "from": username, "text": message["text"],"message_id":message["message_id"]})
                 else:
                     send(sock, {"type": "system",
                                 "text": "You are not in group " + code})

            # ---- Private message to one person ----
            elif kind == "private":
                with lock:
                    target = clients.get(message["to"])
                if target is not None:
                    send(target, {"type": "private", "from": username,
                                  "text": message["text"], "message_id": message["message_id"]})
                else:
                    send(sock, {"type": "system",
                                "text": message["to"] + " is not online"})
                    
            # -------- acknowladge section for RTT -----
            elif kind == "ack":
                with lock:
                    target = clients.get(message["to"])
                if target is not None:
                    send(target,{
                        "type": "ack",
                        "message_id": message["message_id"]
                    })
            # ---- File: just pass it on (Member 3's feature) ----
            elif kind == "file":
                out = {"type": "file", "from": username,
                       "filename": message["filename"], "data": message["data"]}
                if "to" in message:
                    out["to"] = message["to"]
                    with lock:
                        target = clients.get(message["to"])
                    if target is not None:
                        send(target, out)
                else:
                    out["code"] = message["code"]
                    send_to_group(message["code"], out)

            # ---- Call request (voice or video) ----
            # The caller says "call Sara, my port is 6001, mode is voice".
            # We look up the caller's IP and tell Sara.
            elif kind == "call":
                with lock:
                    target = clients.get(message["to"])
                if target is not None:
                    send(target, {"type": "incoming_call",
                                  "from": username,
                                  "ip": client_ip,
                                  "port": message["port"],
                                  "mode": message.get("mode", "voice")})
                else:
                    send(sock, {"type": "system",
                                "text": message["to"] + " is not online"})

            # ---- Call accepted: tell the caller the other person's details ----
            elif kind == "accept":
                with lock:
                    target = clients.get(message["to"])
                if target is not None:
                    send(target, {"type": "call_accepted",
                                  "from": username,
                                  "ip": client_ip,
                                  "port": message["port"],
                                  "mode": message.get("mode", "voice")})

            # ---- Call rejected: tell the caller it was turned down ----
            elif kind == "reject":
                with lock:
                    target = clients.get(message["to"])
                if target is not None:
                    send(target, {"type": "call_rejected", "from": username})

            # Optional lifecycle notice; clients that predate this GUI can ignore it.
            elif kind == "hangup":
                with lock:
                    target = clients.get(message["to"])
                if target is not None:
                    send(target, {"type": "call_ended", "from": username})

    except (OSError, ValueError):
        pass

    finally:
        with lock:
            if username is not None and username in clients:
                del clients[username]
            if username is not None and username in addresses:
                del addresses[username]
            for group in groups.values():
                group["members"].discard(username)
        sock.close()
        send_online_list()


def main():
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server.bind((HOST, PORT))
    server.listen()
    print("Chat server running on port", PORT)

    while True:
        sock, address = server.accept()
        thread = threading.Thread(target=handle_client, args=(sock,))
        thread.daemon = True
        thread.start()


if __name__ == "__main__":
    main()
