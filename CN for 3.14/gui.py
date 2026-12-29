"""Tkinter desktop client for the LAN chat application.

Run this instead of client.py. Chat and file traffic use framed TCP; audio and
video continue to travel directly between the two clients over UDP.
"""

import json
import os
from pathlib import Path
import queue
import socket
import subprocess
import sys
import threading
import time
import tkinter as tk
from tkinter import filedialog, messagebox, simpledialog, ttk
from tkinter import font as tkfont
import uuid

from server import (
    DOWNLOADS_DIR,
    FileReceiver,
    PerformanceTelemetry,
    SERVER_PORT,
    TELEMETRY_CSV,
    build_media_command,
    protocol,
    send_file as stream_file,
)


VOICE_CALLER_PORT = 6001
VOICE_ANSWER_PORT = 6002
VIDEO_CALLER_PORT = 7001
VIDEO_ANSWER_PORT = 7002

BG = "#0b1020"
PANEL = "#151d30"
PANEL_LIGHT = "#242d47"
ACCENT = "#8875ff"
ACCENT_HOVER = "#a092ff"
TEXT = "#f2f3ff"
MUTED = "#a0aac4"
DANGER = "#e45b72"
CHAT_BG = "#0e1628"
INCOMING_BUBBLE = "#1a263b"
OUTGOING_BUBBLE = "#6757db"


def _rounded_rect(canvas, x1, y1, x2, y2, radius, **kwargs):
    radius = min(radius, (x2 - x1) / 2, (y2 - y1) / 2)
    points = [
        x1 + radius, y1, x2 - radius, y1, x2, y1, x2, y1 + radius,
        x2, y2 - radius, x2, y2, x2 - radius, y2, x1 + radius, y2,
        x1, y2, x1, y2 - radius, x1, y1 + radius, x1, y1,
    ]
    return canvas.create_polygon(points, smooth=True, splinesteps=18, **kwargs)


def _draw_gradient(canvas, first, last, horizontal=True):
    canvas.delete("gradient")
    width = max(canvas.winfo_width(), 2)
    height = max(canvas.winfo_height(), 2)
    start = tuple(int(first[index:index + 2], 16) for index in (1, 3, 5))
    end = tuple(int(last[index:index + 2], 16) for index in (1, 3, 5))
    steps = width if horizontal else height
    for step in range(steps):
        fraction = step / max(steps - 1, 1)
        color = "#%02x%02x%02x" % tuple(
            round(start[channel] + (end[channel] - start[channel]) * fraction)
            for channel in range(3)
        )
        if horizontal:
            canvas.create_line(step, 0, step, height, fill=color, tags="gradient")
        else:
            canvas.create_line(0, step, width, step, fill=color, tags="gradient")
    canvas.tag_lower("gradient")


class PillButton(tk.Canvas):
    """A small rounded Tk button with a hover lift/shadow, no image assets."""

    def __init__(self, master, text, command, style="secondary", width=None):
        self.label = text
        self.command = command
        self.kind = style
        self.enabled = True
        widths = {"primary": 106, "danger": 110, "secondary": 116, "quiet": 94}
        self.fixed_width = width or widths.get(style, 116)
        super().__init__(
            master, width=self.fixed_width, height=42, bg=master.cget("bg"),
            highlightthickness=0, borderwidth=0, cursor="hand2",
        )
        self.bind("<Configure>", self._draw)
        self.bind("<Enter>", self._on_enter)
        self.bind("<Leave>", self._on_leave)
        self.bind("<Button-1>", self._on_click)
        self.bind("<Key-Return>", self._on_click)
        self.bind("<Key-space>", self._on_click)
        self.configure(takefocus=True)
        self._hover = False
        self._draw()

    def set_text(self, text):
        self.label = text
        self._draw()

    def set_enabled(self, enabled):
        self.enabled = enabled
        self.configure(cursor="hand2" if enabled else "arrow")
        self._draw()

    def _on_enter(self, event=None):
        if self.enabled:
            self._hover = True
            self._draw()

    def _on_leave(self, event=None):
        self._hover = False
        self._draw()

    def _on_click(self, event=None):
        if self.enabled and self.command:
            self.command()
            return "break"
        return None

    def _draw(self, event=None):
        self.delete("all")
        width = self.winfo_width() if self.winfo_width() > 2 else self.fixed_width
        height = self.winfo_height() if self.winfo_height() > 2 else 42
        if self.kind == "primary":
            fill = ACCENT_HOVER if self._hover else ACCENT
            foreground = "#ffffff"
        elif self.kind == "danger":
            fill = "#c9435b" if self._hover else DANGER
            foreground = "#ffffff"
        elif self.kind == "quiet":
            fill = "#303956" if self._hover else PANEL_LIGHT
            foreground = "#d7d1ff"
        else:
            fill = "#303b57" if self._hover else "#222d44"
            foreground = TEXT
        top = 2 if self._hover else 0
        if self._hover and self.enabled:
            _rounded_rect(self, 3, 5, width - 3, height - 1, 19,
                          fill="#080d1a", outline="")
        _rounded_rect(self, 2, top, width - 2, height - 4 + top, 19,
                      fill=fill if self.enabled else "#252d40", outline="")
        self.create_text(width / 2, height / 2 - 2 + top, text=self.label,
                         fill=foreground if self.enabled else MUTED,
                         font=("Segoe UI Semibold", 9))


def send(sock, message_dict):
    protocol.send_control(sock, message_dict)


class ChatApp:
    def __init__(self, root):
        self.root = root
        self.root.title("Nexa - Local Network Chat")
        self.root.geometry("1120x720")
        self.root.minsize(820, 560)
        self.root.configure(bg=BG)
        self.root.protocol("WM_DELETE_WINDOW", self.close)

        self.incoming = queue.Queue()
        self.outgoing = queue.Queue()
        self.send_lock = threading.Lock()
        self.telemetry = PerformanceTelemetry("gui-chat")
        self.sock = None
        self.username = ""
        self.server_ip = ""
        self.logged_in = False
        self.groups = {}
        self.online_users = []
        self.direct_users = []
        self.conversations = {}
        self.pending_messages = {}
        self.transfer_names = {}
        self.selected_key = None
        self.active_call = None
        self.call_window = None
        self.call_status = None
        self.call_title = None
        self.call_accept_button = None
        self.call_end_button = None
        self.connection_status = tk.StringVar(value="Connect to a server to get started")
        self.transfer_status = tk.StringVar(value="")
        self.telemetry_status = tk.StringVar(value="RTT — · throughput — · UDP loss —")
        self._closed = False
        self.message_font = tkfont.Font(root=self.root, family="Segoe UI", size=10)
        self.message_heading_font = tkfont.Font(
            root=self.root, family="Segoe UI Semibold", size=8,
        )
        self.system_font = tkfont.Font(root=self.root, family="Segoe UI", size=8)

        self._configure_styles()
        self.show_login()
        self.root.after(100, self._drain_messages)

    def _configure_styles(self):
        style = ttk.Style()
        style.theme_use("clam")
        style.configure(
            "TButton", font=("Segoe UI", 10), padding=(12, 8),
            background=PANEL_LIGHT, foreground=TEXT, borderwidth=0,
        )
        style.map(
            "TButton",
            background=[("active", "#303956"), ("disabled", "#20283b")],
            foreground=[("disabled", MUTED)],
        )
        style.configure(
            "Accent.TButton", font=("Segoe UI Semibold", 10), padding=(14, 9),
            background=ACCENT, foreground="#ffffff", borderwidth=0,
        )
        style.map("Accent.TButton", background=[("active", ACCENT_HOVER)])
        style.configure(
            "Danger.TButton", font=("Segoe UI Semibold", 10), padding=(14, 9),
            background=DANGER, foreground="white", borderwidth=0,
        )
        style.map("Danger.TButton", background=[("active", "#c9435b")])
        style.configure(
            "TEntry", padding=10, fieldbackground="#10182a",
            foreground=TEXT, insertcolor=TEXT, borderwidth=0,
        )
        style.configure(
            "File.Horizontal.TProgressbar", troughcolor=CHAT_BG,
            background=ACCENT, bordercolor=CHAT_BG,
            lightcolor=ACCENT, darkcolor=ACCENT,
        )

    def _clear_root(self):
        for child in self.root.winfo_children():
            child.destroy()

    def show_login(self):
        self._clear_root()
        self.logged_in = False

        outer = tk.Frame(self.root, bg=BG)
        outer.pack(fill="both", expand=True)
        card = tk.Frame(outer, bg=PANEL, padx=0, pady=0,
                        highlightbackground="#27324a", highlightthickness=1)
        card.place(relx=0.5, rely=0.48, anchor="center")

        brand = tk.Canvas(card, height=94, width=390, highlightthickness=0, bd=0)
        brand.pack(fill="x")
        brand.bind("<Configure>", lambda event: _draw_gradient(brand, "#5147c8", "#267f9f"))
        brand.create_text(28, 35, text="Nexa", anchor="w", fill="#ffffff",
                          font=("Segoe UI Semibold", 25))
        brand.create_text(30, 67, text="YOUR LOCAL CHAT SPACE", anchor="w",
                          fill="#e6e5ff", font=("Segoe UI Semibold", 8))
        form = tk.Frame(card, bg=PANEL, padx=34, pady=27)
        form.pack(fill="both", expand=True)
        tk.Label(
            form, text="Good conversations start here.",
            bg=PANEL, fg=TEXT, font=("Segoe UI Semibold", 13),
        ).pack(anchor="w", pady=(0, 20))

        tk.Label(form, text="SERVER ADDRESS", bg=PANEL, fg=MUTED,
                 font=("Segoe UI Semibold", 9)).pack(anchor="w")
        self.server_entry = ttk.Entry(form, width=38)
        self.server_entry.insert(0, "127.0.0.1")
        self.server_entry.pack(fill="x", pady=(7, 16))
        tk.Label(form, text="DISPLAY NAME", bg=PANEL, fg=MUTED,
                 font=("Segoe UI Semibold", 9)).pack(anchor="w")
        self.name_entry = ttk.Entry(form, width=38)
        self.name_entry.pack(fill="x", pady=(7, 20))
        self.login_button = PillButton(
            form, text="Connect", style="primary", width=322, command=self.connect,
        )
        self.login_button.pack(fill="x")
        self.login_status = tk.Label(
            form, textvariable=self.connection_status, bg=PANEL,
            fg=MUTED, font=("Segoe UI", 9), wraplength=320, justify="left",
        )
        self.login_status.pack(anchor="w", pady=(14, 0))
        self.name_entry.bind("<Return>", lambda event: self.connect())
        self.server_entry.bind("<Return>", lambda event: self.connect())
        self.server_entry.focus_set()

    def connect(self):
        server_ip = self.server_entry.get().strip()
        username = self.name_entry.get().strip()
        if not server_ip or not username:
            self.connection_status.set("Enter both a server address and display name.")
            return
        if "\n" in username or "\r" in username:
            self.connection_status.set("Display names cannot contain line breaks.")
            return

        self.server_ip = server_ip
        self.username = username
        self.login_button.set_enabled(False)
        self.login_button.set_text("Connecting...")
        self.connection_status.set("Connecting to " + server_ip + "…")
        threading.Thread(
            target=self._connect_worker, args=(server_ip, username), daemon=True,
        ).start()

    def _connect_worker(self, server_ip, username):
        try:
            sock = socket.create_connection((server_ip, SERVER_PORT), timeout=7)
            sock.settimeout(None)
            with self.send_lock:
                self.sock = sock
                protocol.send_control(sock, {"type": "login", "username": username})
            threading.Thread(
                target=self._send_worker, args=(sock,), daemon=True,
            ).start()
            threading.Thread(target=self._listen, args=(sock,), daemon=True).start()
        except OSError as exc:
            if "sock" in locals():
                sock.close()
                self.sock = None
            self.incoming.put({"type": "_connect_error", "text": str(exc)})

    def _listen(self, sock):
        receiver = FileReceiver(folder=DOWNLOADS_DIR, progress=self._file_receive_progress)
        try:
            while True:
                frame = protocol.recv_frame(sock)
                if frame.frame_type == protocol.FILE_METADATA:
                    details = receiver.start(frame)
                    self.incoming.put({"type": "_file_receive_started", **details})
                elif frame.frame_type == protocol.FILE_CHUNK:
                    receiver.add_chunk(frame)
                elif frame.frame_type == protocol.FILE_COMPLETE:
                    self.incoming.put({
                        "type": "_file_received", **receiver.complete(frame),
                    })
                elif frame.frame_type in (
                        protocol.CONTROL, protocol.ACTIVE_CLIENT_LIST,
                        protocol.GROUP_MESSAGE, protocol.PRIVATE_MESSAGE):
                    message = protocol.decode_control(frame)
                    if message.get("type") == "transfer_failed":
                        receiver.abort(message.get("transfer_id"))
                    self.incoming.put(message)
                else:
                    raise protocol.ProtocolError("Unsupported server frame type.")
        except (OSError, EOFError, ValueError) as exc:
            self.incoming.put({"type": "_connection_lost", "text": str(exc)})
        finally:
            receiver.close()
            if not self._closed:
                self.incoming.put({
                    "type": "_connection_lost", "text": "Server connection closed.",
                })

    def _file_receive_progress(self, transfer_id, received, total):
        self.incoming.put({
            "type": "_file_receive_progress",
            "transfer_id": transfer_id,
            "received": received,
            "total": total,
        })

    def _send_worker(self, sock):
        while not self._closed and sock is self.sock:
            message = self.outgoing.get()
            if message is None:
                return
            try:
                with self.send_lock:
                    protocol.send_control(sock, message)
            except OSError as exc:
                self.incoming.put({"type": "_connection_lost", "text": str(exc)})
                return

    def _wire_send(self, message):
        if self.sock is None:
            raise OSError("Not connected to a chat server.")
        with self.send_lock:
            protocol.send_control(self.sock, message)

    def send_message(self, message):
        if self.sock is None or self._closed:
            self.connection_status.set("Not connected to a chat server.")
            return False
        self.outgoing.put(message)
        return True

    def show_chat(self):
        self._clear_root()
        self.logged_in = True
        shell = tk.Frame(self.root, bg=BG)
        shell.pack(fill="both", expand=True)

        sidebar = tk.Frame(shell, bg=PANEL, width=280,
                           highlightbackground="#27324a", highlightthickness=1)
        sidebar.pack(side="left", fill="y")
        sidebar.pack_propagate(False)
        brand = tk.Canvas(sidebar, height=88, highlightthickness=0, bd=0)
        brand.pack(fill="x")
        brand.bind("<Configure>", lambda event: _draw_gradient(brand, "#5147c8", "#267f9f"))
        brand.create_text(20, 32, text="Nexa", anchor="w", fill="#ffffff",
                          font=("Segoe UI Semibold", 22))
        brand.create_text(22, 63, text="CHAT, SHARE, CONNECT", anchor="w",
                          fill="#e6e5ff", font=("Segoe UI Semibold", 8))
        profile = tk.Frame(sidebar, bg="#1c263b", padx=16, pady=13)
        profile.pack(fill="x", padx=12, pady=(12, 13))
        avatar = tk.Canvas(profile, width=38, height=38, bg="#1c263b", highlightthickness=0)
        avatar.pack(side="left", padx=(0, 10))
        avatar.create_oval(2, 2, 36, 36, fill="#39365f", outline="")
        avatar.create_text(19, 19, text=self.username[:1].upper(), fill=ACCENT,
                           font=("Segoe UI Semibold", 14))
        tk.Label(profile, text=self.username, bg="#1c263b", fg=TEXT,
                 font=("Segoe UI Semibold", 10)).pack(anchor="w")
        tk.Label(profile, text="You're signed in", bg="#1c263b", fg=MUTED,
                 font=("Segoe UI", 8)).pack(anchor="w", pady=(2, 0))

        group_heading = tk.Frame(sidebar, bg=PANEL, padx=15, pady=4)
        group_heading.pack(fill="x")
        tk.Label(group_heading, text="GROUP CHATS", bg=PANEL, fg=MUTED,
                 font=("Segoe UI Semibold", 9)).pack(side="left")
        PillButton(group_heading, "New group", self.create_group,
                   style="quiet", width=94).pack(side="right")
        PillButton(sidebar, "Join a group", self.join_group,
                   style="secondary", width=246).pack(fill="x", padx=15, pady=(4, 8))
        self.group_list = tk.Listbox(
            sidebar, height=5, bg=PANEL, fg=TEXT, selectbackground=PANEL_LIGHT,
            selectforeground=ACCENT, borderwidth=0, highlightthickness=0,
            font=("Segoe UI", 10), activestyle="none",
        )
        self.group_list.pack(fill="x", padx=14)
        self.group_list.bind("<<ListboxSelect>>", self._select_group)

        dm_heading = tk.Frame(sidebar, bg=PANEL, padx=16)
        dm_heading.pack(fill="x", pady=(17, 5))
        tk.Label(dm_heading, text="DIRECT CHATS", bg=PANEL, fg=MUTED,
                 font=("Segoe UI Semibold", 9)).pack(anchor="w")
        self.direct_list = tk.Listbox(
            sidebar, height=4, bg=PANEL, fg=TEXT, selectbackground=PANEL_LIGHT,
            selectforeground=ACCENT, borderwidth=0, highlightthickness=0,
            font=("Segoe UI", 10), activestyle="none",
        )
        self.direct_list.pack(fill="x", padx=14)
        self.direct_list.bind("<<ListboxSelect>>", self._select_direct)

        online_heading = tk.Frame(sidebar, bg=PANEL, padx=16)
        online_heading.pack(fill="x", pady=(17, 5))
        tk.Label(online_heading, text="CLIENTS ONLINE", bg=PANEL, fg=MUTED,
                 font=("Segoe UI Semibold", 9)).pack(side="left")
        self.online_count = tk.Label(
            online_heading, text="0", bg=PANEL, fg=ACCENT, font=("Segoe UI Semibold", 9),
        )
        self.online_count.pack(side="right")
        self.online_list = tk.Listbox(
            sidebar, height=6, bg=PANEL, fg=TEXT, selectbackground=PANEL_LIGHT,
            selectforeground=ACCENT, borderwidth=0, highlightthickness=0,
            font=("Segoe UI", 10), activestyle="none",
        )
        self.online_list.pack(fill="both", expand=True, padx=14, pady=(0, 6))
        self.online_list.bind("<Double-Button-1>", self._open_selected_user)
        PillButton(sidebar, "Open direct chat", self._open_selected_user,
                   style="quiet", width=246).pack(fill="x", padx=15, pady=(0, 14))

        content = tk.Frame(shell, bg=CHAT_BG)
        content.pack(side="left", fill="both", expand=True)
        accent_line = tk.Canvas(content, height=5, highlightthickness=0, bd=0)
        accent_line.pack(fill="x")
        accent_line.bind(
            "<Configure>",
            lambda event: _draw_gradient(accent_line, "#6554e8", "#267f9f"),
        )
        header = tk.Frame(content, bg=PANEL, padx=20, pady=13)
        header.pack(fill="x")
        heading = tk.Frame(header, bg=PANEL)
        heading.pack(side="left", fill="x", expand=True)
        self.chat_title = tk.Label(
            heading, text="Your conversations", bg=PANEL, fg=TEXT,
            font=("Segoe UI Semibold", 16),
        )
        self.chat_title.pack(anchor="w")
        self.chat_subtitle = tk.Label(
            heading, text="Choose a group or open a direct chat to get started.",
            bg=PANEL, fg=MUTED, font=("Segoe UI", 9),
        )
        self.chat_subtitle.pack(anchor="w", pady=(2, 0))
        self.leave_button = PillButton(header, "Leave group", self.leave_group,
                                       style="quiet", width=108)
        self.video_button = PillButton(
            header, "Video call", lambda: self.start_outgoing_call("video"),
            style="quiet", width=100,
        )
        self.voice_button = PillButton(
            header, "Voice call", lambda: self.start_outgoing_call("voice"),
            style="quiet", width=96,
        )

        self.transcript_frame = tk.Frame(content, bg=CHAT_BG)
        self.transcript_frame.pack(fill="both", expand=True, padx=18, pady=(15, 8))
        self.transcript = tk.Canvas(
            self.transcript_frame, bg=CHAT_BG, highlightthickness=0, bd=0,
        )
        scrollbar = ttk.Scrollbar(
            self.transcript_frame, orient="vertical", command=self.transcript.yview,
        )
        self.transcript.configure(yscrollcommand=scrollbar.set)
        self.transcript.pack(side="left", fill="both", expand=True)
        scrollbar.pack(side="right", fill="y")
        self.transcript.bind("<Configure>", lambda event: self._show_conversation())
        self.transcript.bind("<MouseWheel>", self._scroll_messages)

        composer = tk.Frame(content, bg=CHAT_BG, padx=18, pady=8)
        composer.pack(fill="x")
        composer_card = tk.Canvas(
            composer, height=72, bg=CHAT_BG, highlightthickness=0, bd=0,
        )
        composer_card.pack(fill="x")
        composer_inner = tk.Frame(composer_card, bg=PANEL, padx=10, pady=9)
        composer_window = composer_card.create_window(
            10, 7, anchor="nw", window=composer_inner,
        )

        def resize_composer(event):
            composer_card.delete("composer-bg")
            _rounded_rect(
                composer_card, 2, 2, event.width - 3, event.height - 3, 25,
                fill=PANEL, outline="#2a354e", width=1, tags="composer-bg",
            )
            composer_card.tag_lower("composer-bg")
            composer_card.itemconfigure(composer_window, width=max(100, event.width - 20))

        composer_card.bind("<Configure>", resize_composer)
        self.message_entry = tk.Text(
            composer_inner, height=2, bg=PANEL, fg=TEXT, insertbackground=ACCENT,
            font=("Segoe UI", 10), wrap="word", borderwidth=0, padx=7, pady=5,
        )
        self.message_entry.pack(side="left", fill="both", expand=True)
        self.message_entry.bind("<Return>", self._send_on_return)
        self.message_entry.bind("<Shift-Return>", self._insert_newline)
        PillButton(composer_inner, "Attach", self.send_file,
                   style="quiet", width=78).pack(side="left", padx=(6, 5))
        PillButton(composer_inner, "Send", self.send_chat_message,
                   style="primary", width=78).pack(side="left")
        footer = tk.Frame(content, bg=CHAT_BG, padx=22)
        footer.pack(fill="x", pady=(0, 9))
        tk.Label(footer, textvariable=self.connection_status, bg=CHAT_BG, fg=MUTED,
                 font=("Segoe UI", 8)).pack(side="left")
        self.file_progressbar = ttk.Progressbar(
            footer, orient="horizontal", length=105, mode="determinate", maximum=100,
            style="File.Horizontal.TProgressbar",
        )
        self.file_progressbar.pack(side="left", padx=(12, 5))
        tk.Label(footer, textvariable=self.transfer_status, bg=CHAT_BG, fg=MUTED,
                 font=("Segoe UI", 8)).pack(side="left")
        tk.Label(footer, textvariable=self.telemetry_status, bg=CHAT_BG, fg=MUTED,
                 font=("Segoe UI", 8)).pack(side="left", padx=(12, 0))
        tk.Label(footer, text="Enter to send  ·  Shift+Enter for a new line",
                 bg=CHAT_BG, fg="#7e8ba6", font=("Segoe UI", 8)).pack(side="right")

        self._refresh_group_list()
        self._refresh_direct_list()
        self._refresh_online_list()
        self._update_header_actions()

    def create_group(self):
        name = simpledialog.askstring("Create a group", "What should this group be called?",
                                      parent=self.root)
        if name is None:
            return
        name = name.strip()
        if not name:
            self.connection_status.set("A group needs a name.")
            return
        if self.send_message({"type": "create", "name": name}):
            self.connection_status.set("Creating “" + name + "”…")

    def join_group(self):
        code = simpledialog.askstring("Join a group", "Enter the group's invite code:",
                                      parent=self.root)
        if code is None:
            return
        code = code.strip()
        if not code:
            self.connection_status.set("Enter a group code to join.")
            return
        code = code.upper()
        self.send_message({"type": "join", "code": code})
        self.connection_status.set("Joining group " + code + "…")

    def leave_group(self):
        key = self.selected_key
        if not key or not key.startswith("group:"):
            return
        code = key.split(":", 1)[1]
        if not messagebox.askyesno("Leave group", "Leave this group?", parent=self.root):
            return
        if not self.send_message({"type": "leave", "code": code}):
            return
        self.groups.pop(code, None)
        self.selected_key = None
        self._refresh_group_list()
        self._update_header_actions()
        self._show_conversation()
        self.connection_status.set("You left group " + code + ".")

    def _refresh_group_list(self):
        if not hasattr(self, "group_list") or not self.group_list.winfo_exists():
            return
        self.group_list.delete(0, "end")
        for code, name in self.groups.items():
            label = name if name else "Group " + code
            self.group_list.insert("end", label + "  ·  " + code)

    def _refresh_direct_list(self):
        if not hasattr(self, "direct_list") or not self.direct_list.winfo_exists():
            return
        self.direct_list.delete(0, "end")
        for username in self.direct_users:
            self.direct_list.insert("end", username)

    def _refresh_online_list(self):
        if not hasattr(self, "online_list") or not self.online_list.winfo_exists():
            return
        self.online_list.delete(0, "end")
        names = [name for name in self.online_users if name != self.username]
        for name in names:
            self.online_list.insert("end", "●  " + name)
        self.online_count.configure(text=str(len(self.online_users)))

    def _select_group(self, event=None):
        selection = self.group_list.curselection()
        if selection:
            code = list(self.groups.keys())[selection[0]]
            self.selected_key = "group:" + code
            self._show_conversation()
            self._update_header_actions()

    def _select_direct(self, event=None):
        selection = self.direct_list.curselection()
        if selection:
            self._open_direct(self.direct_users[selection[0]])

    def _open_selected_user(self, event=None):
        selection = self.online_list.curselection()
        if not selection:
            return
        username = self.online_list.get(selection[0]).split("  ", 1)[-1]
        self._open_direct(username)

    def _open_direct(self, username):
        if username == self.username:
            return
        if username not in self.direct_users:
            self.direct_users.append(username)
            self._refresh_direct_list()
        self.selected_key = "direct:" + username
        self._show_conversation()
        self._update_header_actions()

    def _update_header_actions(self):
        key = self.selected_key or ""
        is_group = key.startswith("group:")
        is_direct = key.startswith("direct:")
        self.leave_button.pack_forget()
        self.voice_button.pack_forget()
        self.video_button.pack_forget()
        if is_group:
            self.leave_button.pack(side="right")
        elif is_direct:
            self.video_button.pack(side="right", padx=(8, 0))
            self.voice_button.pack(side="right")

    def _wrap_message(self, text, font, max_width):
        lines = []
        for paragraph in text.splitlines() or [""]:
            words = paragraph.split()
            if not words:
                lines.append("")
                continue
            line = ""
            for word in words:
                candidate = word if not line else line + " " + word
                if line and font.measure(candidate) > max_width:
                    lines.append(line)
                    line = word
                else:
                    line = candidate
            lines.append(line)
        return lines or [""]

    def _scroll_messages(self, event):
        self.transcript.yview_scroll(int(-event.delta / 120), "units")
        return "break"

    def _show_conversation(self):
        key = self.selected_key
        canvas = self.transcript
        canvas.delete("all")
        width = max(canvas.winfo_width(), 500)
        margin = 19
        y = 16
        if not key:
            self.chat_title.configure(text="Your conversations")
            self.chat_subtitle.configure(text="Choose a group or open a direct chat to get started.")
            canvas.create_text(
                width / 2, 100, text="Your chats, all in one place",
                fill=TEXT, font=("Segoe UI Semibold", 18),
            )
            canvas.create_text(
                width / 2, 136, text="Create a group or select someone online to start talking.",
                fill=MUTED, font=("Segoe UI", 10),
            )
            canvas.configure(scrollregion=(0, 0, width, 180))
            return
        if key.startswith("group:"):
            code = key.split(":", 1)[1]
            name = self.groups.get(code, "Group " + code)
            self.chat_title.configure(text=name)
            self.chat_subtitle.configure(text="Group conversation  ·  Invite code " + code)
        else:
            username = key.split(":", 1)[1]
            self.chat_title.configure(text=username)
            self.chat_subtitle.configure(text="Private conversation")

        messages = self.conversations.get(key, [])
        if not messages:
            empty_title = "Start the conversation" if key.startswith("direct:") else "Say hello to the group"
            canvas.create_text(
                width / 2, 95, text=empty_title, fill=TEXT,
                font=("Segoe UI Semibold", 16),
            )
            canvas.create_text(
                width / 2, 126, text="Your messages will appear here.",
                fill=MUTED, font=("Segoe UI", 10),
            )
        for kind, sender_name, body, stamp in messages:
            if kind == "system":
                label_width = max(width - 90, 220)
                lines = self._wrap_message(body, self.system_font, label_width)
                line_height = 15
                line_count = len(lines)
                pill_width = min(width - 40, max(120, max(
                    self.system_font.measure(line)
                    for line in lines
                ) + 28))
                left = (width - pill_width) / 2
                height = line_count * line_height + 15
                _rounded_rect(canvas, left, y, left + pill_width, y + height, 12,
                              fill="#202a40", outline="")
                canvas.create_text(
                    width / 2, y + height / 2, text="\n".join(lines), width=label_width,
                    fill=MUTED, font=("Segoe UI", 8), justify="center",
                )
                y += height + 12
            else:
                mine = sender_name == self.username
                text_font = self.message_font
                heading_font = self.message_heading_font
                max_text_width = max(150, min(520, int(width * 0.66) - 30))
                lines = self._wrap_message(body, text_font, max_text_width)
                content_width = max(text_font.measure(line) for line in lines)
                header_width = heading_font.measure(sender_name) + heading_font.measure(stamp) + 32
                bubble_width = min(max_text_width + 28,
                                   max(118, content_width + 28, header_width))
                line_height = text_font.metrics("linespace") + 3
                bubble_height = 43 + line_height * len(lines)
                left = width - margin - bubble_width if mine else margin
                fill = OUTGOING_BUBBLE if mine else INCOMING_BUBBLE
                outline = "" if mine else "#2b3852"
                _rounded_rect(canvas, left, y, left + bubble_width, y + bubble_height,
                              15, fill=fill, outline=outline, width=1 if outline else 0)
                header_color = "#efedff" if mine else ACCENT
                body_color = "#ffffff" if mine else TEXT
                canvas.create_text(
                    left + 13, y + 12, text=sender_name, anchor="w",
                    fill=header_color, font=heading_font,
                )
                canvas.create_text(
                    left + bubble_width - 12, y + 12, text=stamp, anchor="e",
                    fill="#ded9ff" if mine else MUTED,
                    font=("Segoe UI", 8),
                )
                canvas.create_text(
                    left + 13, y + 33, text="\n".join(lines), anchor="nw",
                    fill=body_color, font=text_font,
                )
                y += bubble_height + 11
        canvas.configure(scrollregion=(0, 0, width, max(y + 15, canvas.winfo_height())))
        canvas.yview_moveto(1)

    def _append_conversation(self, key, kind, sender_name, body):
        stamp = time.strftime("%H:%M")
        self.conversations.setdefault(key, []).append((kind, sender_name, body, stamp))
        if key == self.selected_key:
            self._show_conversation()

    def _send_on_return(self, event):
        if event.state & 0x0001:
            return None
        self.send_chat_message()
        return "break"

    def _insert_newline(self, event):
        self.message_entry.insert("insert", "\n")
        return "break"

    def send_chat_message(self):
        text = self.message_entry.get("1.0", "end-1c").strip()
        if not text:
            return
        key = self.selected_key or ""
        if key.startswith("group:"):
            code = key.split(":", 1)[1]
            message = {"type": "msg", "code": code, "text": text,
                       "message_id": str(uuid.uuid4())}
        elif key.startswith("direct:"):
            target = key.split(":", 1)[1]
            message = {"type": "private", "to": target, "text": text,
                       "message_id": str(uuid.uuid4())}
        else:
            self.connection_status.set("Choose a group or direct message before sending.")
            return

        message_id = message["message_id"]
        self.pending_messages[message_id] = (
            time.perf_counter(), len(text.encode("utf-8")),
        )
        if self.send_message(message):
            if key.startswith("direct:"):
                self._append_conversation(key, "message", self.username, text)
            self.message_entry.delete("1.0", "end")
            self.message_entry.focus_set()
        else:
            self.pending_messages.pop(message_id, None)

    def send_file(self):
        key = self.selected_key or ""
        if not key:
            self.connection_status.set("Choose a conversation before attaching a file.")
            return
        path = filedialog.askopenfilename(parent=self.root)
        if not path:
            return
        if key.startswith("group:"):
            destination = {"code": key.split(":", 1)[1]}
        else:
            destination = {"to": key.split(":", 1)[1]}
        self.transfer_status.set("Preparing " + Path(path).name + "…")
        self.file_progressbar.configure(value=0)
        threading.Thread(
            target=self._send_file_worker,
            args=(path, key, destination),
            daemon=True,
        ).start()

    def _send_file_worker(self, path, conversation_key, destination):
        filename = Path(path).name
        last_update = [0.0]

        def report_progress(sent, total):
            now = time.monotonic()
            if sent == total or now - last_update[0] >= 0.1:
                last_update[0] = now
                self.incoming.put({
                    "type": "_file_send_progress", "filename": filename,
                    "sent": sent, "total": total,
                })

        try:
            result = stream_file(
                self.sock, path, self.send_lock, destination, report_progress,
            )
            self.telemetry.record_payload(
                result["size"], duration_seconds=result["elapsed_seconds"],
            )
            self.incoming.put({
                "type": "_file_send_complete", "filename": result["filename"],
                "size": result["size"], "conversation_key": conversation_key,
            })
        except (OSError, ValueError) as exc:
            self.incoming.put({
                "type": "_file_send_error", "filename": filename, "text": str(exc),
            })

    def _refresh_telemetry_status(self):
        values = self.telemetry.snapshot()
        rtt = values["average_rtt_ms"]
        throughput = values["throughput_kbps"]
        loss = values["udp_packet_loss_percent"]
        self.telemetry_status.set(
            "RTT {} · throughput {} · UDP loss {}".format(
                "{:.1f} ms".format(rtt) if rtt is not None else "—",
                "{:.1f} kbps".format(throughput) if throughput is not None else "—",
                "{:.1f}%".format(loss) if loss is not None else "—",
            )
        )

    def start_outgoing_call(self, mode):
        if self.active_call is not None:
            self.connection_status.set("Finish the current call before starting another.")
            return
        key = self.selected_key or ""
        if not key.startswith("direct:"):
            self.connection_status.set("Open a direct message to the person you want to call.")
            return
        peer = key.split(":", 1)[1]
        port = VIDEO_CALLER_PORT if mode == "video" else VOICE_CALLER_PORT
        self.active_call = {
            "peer": peer, "mode": mode, "state": "calling",
            "process": None, "outgoing": True, "accepted": False,
        }
        if not self.send_message({"type": "call", "to": peer, "port": port, "mode": mode}):
            self.active_call = None
            return
        self._open_call_window()
        self._render_call_window("Calling " + peer + "…", "Waiting for them to answer.")
        self.root.after(45000, self._call_timeout)

    def _call_timeout(self):
        call = self.active_call
        if call and call["state"] == "calling":
            self._end_call("No answer. Call ended.", notify=True)

    def _handle_incoming_call(self, message):
        if self.active_call is not None:
            self.send_message({"type": "reject", "to": message["from"]})
            return
        self.active_call = {
            "peer": message["from"], "mode": message.get("mode", "voice"),
            "state": "incoming", "process": None, "outgoing": False,
            "ip": message["ip"], "port": message["port"],
            "accepted": False, "accept_pending": False,
        }
        self._open_call_window()
        self._render_call_window(
            message["from"] + " is calling",
            "Incoming " + self.active_call["mode"] + " call",
        )
        if self.root.state() == "iconic":
            self.root.deiconify()
            self.root.lift()

    def _open_call_window(self):
        if self.call_window is not None and self.call_window.winfo_exists():
            self.call_window.lift()
            return
        window = tk.Toplevel(self.root)
        self.call_window = window
        window.title("Nexa call")
        window.geometry("390x270")
        window.resizable(False, False)
        window.configure(bg=PANEL)
        window.transient(self.root)
        window.protocol("WM_DELETE_WINDOW", self._close_call_window)
        body = tk.Frame(window, bg=PANEL, padx=28, pady=26)
        body.pack(fill="both", expand=True)
        tk.Label(body, text="CALL", bg=PANEL, fg=ACCENT,
                 font=("Segoe UI Semibold", 9)).pack(anchor="w")
        self.call_title = tk.Label(
            body, text="", bg=PANEL, fg=TEXT, font=("Segoe UI Semibold", 21),
        )
        self.call_title.pack(anchor="w", pady=(7, 4))
        self.call_status = tk.Label(
            body, text="", bg=PANEL, fg=MUTED, font=("Segoe UI", 10),
        )
        self.call_status.pack(anchor="w", pady=(0, 22))
        actions = tk.Frame(body, bg=PANEL)
        actions.pack(fill="x", side="bottom")
        self.call_accept_button = PillButton(
            actions, text="Accept", style="primary", width=145,
            command=self.accept_call,
        )
        self.call_end_button = PillButton(
            actions, text="End call", style="danger", width=145,
            command=self.end_call,
        )
        self._update_call_controls()

    def _render_call_window(self, title, status):
        self._open_call_window()
        if self.call_title is not None and self.call_title.winfo_exists():
            self.call_title.configure(text=title)
            self.call_status.configure(text=status)
        self._update_call_controls()

    def _update_call_controls(self):
        if self.call_window is None or not self.call_window.winfo_exists():
            return
        call = self.active_call
        self.call_accept_button.pack_forget()
        self.call_end_button.pack_forget()
        if call and call["state"] == "incoming":
            self.call_accept_button.pack(side="left", fill="x", expand=True, padx=(0, 8))
            self.call_end_button.set_text("Decline")
            self.call_end_button.pack(side="left", fill="x", expand=True)
        elif call and call["state"] in ("calling", "starting", "active"):
            self.call_end_button.set_text("Cancel call" if call["state"] in ("calling", "starting")
                                          else "End call")
            self.call_end_button.pack(fill="x")

    def accept_call(self):
        call = self.active_call
        if not call or call["state"] != "incoming":
            return
        my_port = VIDEO_ANSWER_PORT if call["mode"] == "video" else VOICE_ANSWER_PORT
        call["state"] = "starting"
        call["accept_pending"] = True
        call["accept_port"] = my_port
        self._render_call_window("Starting " + call["mode"] + " call", "Preparing media devices.")
        self._start_media(call, my_port, call["ip"], call["port"])

    def _start_media(self, call, my_port, other_ip, other_port):
        try:
            args = build_media_command(
                call["mode"], my_port, other_ip, other_port,
            )
        except ValueError as exc:
            self.connection_status.set("Could not start call: " + str(exc))
            call["error"] = str(exc)
            self._end_call("Invalid call setup.", notify=True)
            return
        script_path = Path(args[1])
        try:
            options = {
                "cwd": str(script_path.parent), "stdin": subprocess.PIPE,
                "stdout": subprocess.PIPE, "stderr": subprocess.DEVNULL,
                "text": True,
            }
            if os.name == "nt":
                options["creationflags"] = getattr(subprocess, "CREATE_NO_WINDOW", 0)
            process = subprocess.Popen(args, **options)
        except OSError as exc:
            self.connection_status.set("Could not start " + call["mode"] + " call: " + str(exc))
            call["error"] = str(exc)
            self._end_call("Call could not start: " + str(exc), notify=True)
            return

        call["process"] = process
        call["state"] = "starting"
        self._render_call_window(
            "Starting " + call["mode"] + " call", "Waiting for media devices.",
        )
        threading.Thread(target=self._watch_call_process, args=(process,), daemon=True).start()

    def _watch_call_process(self, process):
        for raw_line in process.stdout or ():
            line = raw_line.rstrip("\r\n")
            if line == "MEDIA_READY":
                self.incoming.put({
                    "type": "_call_media_ready", "pid": process.pid,
                })
            elif line.startswith("NETPULSE_METRICS "):
                try:
                    metrics = json.loads(line[len("NETPULSE_METRICS "):])
                except json.JSONDecodeError:
                    continue
                self.incoming.put({"type": "_call_media_stats", **metrics})
            elif line.startswith("CALL_ERROR "):
                self.incoming.put({
                    "type": "_call_media_error",
                    "text": line[len("CALL_ERROR "):],
                })
        return_code = process.wait()
        self.incoming.put({
            "type": "_call_process_exit", "pid": process.pid, "return_code": return_code,
        })

    def end_call(self):
        call = self.active_call
        if not call:
            self._close_call_window()
            return
        if call["state"] == "incoming" or call.get("accept_pending"):
            self.send_message({"type": "reject", "to": call["peer"]})
            self._end_call("Call declined.", notify=False)
        else:
            self._end_call("Call ended.", notify=True)

    def _end_call(self, reason, notify):
        call = self.active_call
        if not call:
            self._close_call_window()
            return
        self.active_call = None
        call["state"] = "ended"
        if notify:
            signal = "reject" if call.get("accept_pending") else "hangup"
            self.send_message({"type": signal, "to": call["peer"]})
        process = call.get("process")
        if process is not None and process.poll() is None:
            threading.Thread(target=self._stop_process, args=(process,), daemon=True).start()
        self._render_call_window("Call ended", reason)
        self.root.after(1800, self._close_call_window)

    @staticmethod
    def _stop_process(process):
        try:
            if process.stdin:
                process.stdin.write("q\n")
                process.stdin.flush()
            process.wait(timeout=2)
        except (BrokenPipeError, OSError, subprocess.TimeoutExpired):
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=2)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()

    def _close_call_window(self):
        if self.active_call is not None:
            self.end_call()
            return
        if self.call_window is not None and self.call_window.winfo_exists():
            self.call_window.destroy()
        self.call_window = None
        self.call_title = None
        self.call_status = None
        self.call_accept_button = None
        self.call_end_button = None

    def _handle_event(self, message):
        kind = message.get("type")
        if kind == "_connect_error":
            self.login_button.set_enabled(True)
            self.login_button.set_text("Connect")
            self.connection_status.set("Could not connect: " + message["text"])
        elif kind == "_connection_lost":
            if self.sock is not None:
                try:
                    self.sock.close()
                except OSError:
                    pass
                self.sock = None
            if self.active_call is not None:
                self._end_call("Disconnected from chat server.", notify=False)
            self.connection_status.set(message.get("text") or "Connection closed.")
            if not self.logged_in:
                self.login_button.set_enabled(True)
                self.login_button.set_text("Connect")
        elif kind == "_call_process_exit":
            call = self.active_call
            if call and call.get("process") and call["process"].pid == message["pid"]:
                self._end_call(
                    call.get("error") or (
                        "The media process stopped (exit code " +
                        str(message["return_code"]) + ")."
                    ), notify=True,
                )
        elif kind == "_call_media_ready":
            call = self.active_call
            if call and call.get("process") and call["process"].pid == message["pid"] \
                    and call["state"] == "starting":
                if call.get("accept_pending"):
                    if not self.send_message({
                            "type": "accept", "to": call["peer"],
                            "port": call["accept_port"], "mode": call["mode"],
                    }):
                        self._end_call("Could not send call acceptance.", notify=False)
                        return
                    call["accept_pending"] = False
                call["accepted"] = True
                call["state"] = "active"
                self._render_call_window(
                    "In a " + call["mode"] + " call",
                    "Connected with " + call["peer"],
                )
        elif kind == "_call_media_stats":
            loss = message.get("udp_packet_loss_percent")
            if loss is not None:
                self.telemetry.set_udp_packet_loss(loss)
            payload_bytes = message.get("payload_bytes", 0)
            duration = message.get("elapsed_seconds", 0)
            if payload_bytes and duration:
                self.telemetry.record_payload(payload_bytes, duration_seconds=duration)
            self._refresh_telemetry_status()
        elif kind == "_call_media_error":
            if self.active_call is not None:
                self.active_call["error"] = message["text"]
            self.connection_status.set(message["text"])
            if self.call_status is not None and self.call_status.winfo_exists():
                self.call_status.configure(text=message["text"])
        elif kind == "_file_receive_started":
            self.transfer_names[message["transfer_id"]] = message["filename"]
            self.transfer_status.set(
                "Receiving {} from {}".format(message["filename"], message["from"]),
            )
            self.file_progressbar.configure(value=0)
        elif kind in ("_file_receive_progress", "_file_send_progress"):
            sent = message.get("sent", message.get("received", 0))
            total = message.get("total", 0)
            self.file_progressbar.configure(
                value=(sent * 100 / total) if total else 100,
            )
            filename = message.get("filename") or self.transfer_names.get(
                message.get("transfer_id"), "file",
            )
            self.transfer_status.set(
                "Transferring {} · {} / {} bytes".format(filename, sent, total),
            )
        elif kind == "_file_send_complete":
            self.file_progressbar.configure(value=100)
            self.transfer_status.set(
                "Sent {} ({} bytes)".format(message["filename"], message["size"]),
            )
            self._append_conversation(
                message["conversation_key"], "system", "",
                "You shared " + message["filename"],
            )
            self._refresh_telemetry_status()
        elif kind == "_file_send_error":
            self.transfer_status.set("File transfer failed: " + message["text"])
            self.connection_status.set("Could not send file: " + message["text"])
        elif kind == "_file_received":
            transfer_id = message["transfer_id"]
            self.transfer_names.pop(transfer_id, None)
            self.file_progressbar.configure(value=100)
            self.transfer_status.set(
                "Received {} · saved to downloads".format(message["filename"]),
            )
            self.connection_status.set(
                "Received {} · saved to downloads".format(message["filename"]),
            )
            code = message.get("code")
            if code:
                key = "group:" + code
            else:
                key = "direct:" + message["from"]
                if message["from"] not in self.direct_users:
                    self.direct_users.append(message["from"])
                    self._refresh_direct_list()
            self._append_conversation(
                key, "system", "",
                message["from"] + " shared " + message["filename"] +
                " · saved to downloads",
            )
        elif kind == "transfer_failed":
            self.transfer_names.pop(message.get("transfer_id"), None)
            self.transfer_status.set(
                "File transfer failed: " + message.get("text", "unknown error"),
            )
        elif kind == "login_failed":
            try:
                if self.sock:
                    self.sock.close()
            except OSError:
                pass
            self.sock = None
            self.login_button.set_enabled(True)
            self.login_button.set_text("Connect")
            self.connection_status.set(message.get("text", "Login failed."))
        elif kind == "system":
            text = message.get("text", "")
            if text == "Welcome " + self.username + "!":
                if not self.logged_in:
                    self.show_chat()
                self.connection_status.set("Connected to " + self.server_ip)
            elif self.active_call and self.active_call["state"] == "calling" and \
                    text == self.active_call["peer"] + " is not online":
                self._end_call(text + ".", notify=False)
                self.connection_status.set(text)
            else:
                self.connection_status.set(text)
                if "is not online" not in text and "Invalid group code" not in text:
                    self._append_conversation(self.selected_key or "system",
                                              "system", "", text)
        elif kind == "created":
            self.groups[message["code"]] = message["name"]
            self._refresh_group_list()
            self.selected_key = "group:" + message["code"]
            self._update_header_actions()
            self._show_conversation()
            self.connection_status.set("Group created · invite code " + message["code"])
        elif kind == "joined":
            self.groups[message["code"]] = message.get("name", "")
            self._refresh_group_list()
            self.selected_key = "group:" + message["code"]
            self._update_header_actions()
            self._show_conversation()
            self.connection_status.set("Joined " + self.groups[message["code"]] +
                                       " · invite code " + message["code"])
        elif kind == "users":
            self.online_users = message.get("list", [])
            self.telemetry.number_of_clients = len(self.online_users)
            self._refresh_online_list()
        elif kind == "msg":
            key = "group:" + message["code"]
            self._append_conversation(key, "message", message["from"], message["text"])
            self.send_message({
                "type": "ack", "to": message["from"],
                "message_id": message["message_id"],
            })
        elif kind == "private":
            key = "direct:" + message["from"]
            if message["from"] not in self.direct_users:
                self.direct_users.append(message["from"])
                self._refresh_direct_list()
            self._append_conversation(key, "message", message["from"], message["text"])
            self.send_message({
                "type": "ack", "to": message["from"],
                "message_id": message["message_id"],
            })
        elif kind == "ack":
            message_id = message.get("message_id")
            pending = self.pending_messages.pop(message_id, None)
            if pending is not None:
                start_time, payload_bytes = pending
                rtt = (time.perf_counter() - start_time) * 1000
                self.telemetry.record_rtt(rtt)
                self.telemetry.record_payload(
                    payload_bytes, duration_seconds=rtt / 1000,
                )
                self.connection_status.set("Message delivered · " + format(rtt, ".1f") + " ms")
                self._refresh_telemetry_status()
        elif kind == "delivery_failed":
            self.pending_messages.pop(message.get("message_id"), None)
            self.connection_status.set(
                "Message not delivered: " + message.get("text", "unknown error"),
            )
        elif kind == "transfer_status":
            self.transfer_status.set(message.get("text", "File transfer updated."))
        elif kind == "incoming_call":
            self._handle_incoming_call(message)
        elif kind == "call_accepted":
            call = self.active_call
            if call and call["state"] == "calling" and call["peer"] == message["from"]:
                my_port = VIDEO_CALLER_PORT if call["mode"] == "video" else VOICE_CALLER_PORT
                self._start_media(call, my_port, message["ip"], message["port"])
            else:
                self.send_message({"type": "hangup", "to": message["from"]})
        elif kind == "call_rejected":
            call = self.active_call
            if call and call["peer"] == message["from"]:
                self._end_call(message["from"] + " declined the call.", notify=False)
        elif kind == "call_ended":
            call = self.active_call
            if call and call["peer"] == message["from"]:
                self._end_call(message["from"] + " ended the call.", notify=False)

    def _drain_messages(self):
        while True:
            try:
                message = self.incoming.get_nowait()
            except queue.Empty:
                break
            self._handle_event(message)
        self.root.after(100, self._drain_messages)

    def close(self):
        self._closed = True
        call = self.active_call
        if call:
            if self.send_lock.acquire(timeout=0.1):
                try:
                    if self.sock is not None:
                        protocol.send_control(self.sock, {
                            "type": "hangup", "to": call["peer"],
                        })
                except OSError:
                    pass
                finally:
                    self.send_lock.release()
            process = call.get("process")
            if process is not None and process.poll() is None:
                threading.Thread(
                    target=self._stop_process, args=(process,), daemon=True,
                ).start()
        if self.sock is not None:
            try:
                self.sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                self.sock.close()
            except OSError:
                pass
        self.outgoing.put(None)
        self.root.destroy()
        self.telemetry.save_csv(TELEMETRY_CSV)


def main():
    root = tk.Tk()
    ChatApp(root)
    root.mainloop()


if __name__ == "__main__":
    main()
