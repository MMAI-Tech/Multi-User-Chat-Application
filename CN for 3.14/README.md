# NetPulse Corp LAN Chat — CSC-203 CCP

A threaded Python TCP chat server with Tkinter GUI and console clients, room
and private messaging, chunked TCP file sharing, direct UDP voice/video calls,
and CSV performance telemetry. The existing dark Nexa GUI and direct peer
calling model are retained.

## Architecture and transports

- `server.py` accepts concurrent TCP clients, assigns usernames, synchronizes
  the online directory, enforces room membership, routes private messages, and
  coordinates direct calls.
- `client.py` is the console client; `gui.py` is the dark-themed Tkinter client.
  GUI network reads, writes, call subprocesses, and file work do not run on the
  Tk event thread.
- `server.py` also contains the shared framing, file-transfer, configuration,
  and telemetry helpers to keep the project compact. TCP frames contain a
  4-byte network-order frame length, 2-byte header length, typed JSON header,
  and payload. CONTROL, ACTIVE_CLIENT_LIST, GROUP_MESSAGE, PRIVATE_MESSAGE,
  FILE_METADATA, FILE_CHUNK, and FILE_COMPLETE use TCP framing. File transfers
  stream metadata and 64 KiB binary chunks; size and SHA-256 are verified,
  downloads are path-safe, and interrupted partial files are removed.
- `call.py` and `video_call.py` are separate voice and video entrypoints. Both
  stream directly over UDP using a separate typed header with sequence number,
  monotonic timestamp, and payload length. Sequence gaps and out-of-order
  packets are measured independently from TCP.
- The GUI starts the local media process before signaling acceptance. It only
  tells the caller the call was accepted after the media process reports that
  its UDP socket and required audio/video devices are ready. Startup failures
  reject the call and report the device or socket error instead of appearing
  as an accepted call that immediately ends.
- UDP receive timeouts and transient Windows ICMP port-unreachable resets do
  not end a media session. Packet-loss telemetry remains unknown until inbound
  sequence data exists; it is not shown as a call-ended status.
- `server.py`, `client.py`, `gui.py`, `call.py`, and `video_call.py` share
  telemetry helpers for average RTT, application-payload throughput (protocol
  headers excluded), and UDP loss; results append to `logs/telemetry.csv`.

Older newline-delimited JSON clients can still exchange chat/control messages
with the server. File transfer requires the updated framed-protocol client;
legacy Base64 file messages are deliberately rejected.

## Install

Use Python 3.9 or newer. Tkinter is included in standard Windows Python
installations; on Linux it may need to be installed through the OS package
manager. The media dependencies are needed only for calls.

```powershell
python -m pip install -r requirements.txt
```

## Run

Start the server on the computer that hosts the room:

```powershell
python server.py
```

Start either client on each device:

```powershell
python gui.py
python client.py
```

In the GUI, enter the server computer's LAN IPv4 address and a display name.
The console client prompts for both. Console commands include `/create NAME`,
`/join CODE`, `/leave CODE`, `/msg CODE TEXT`, `/pm USER TEXT`,
`/file CODE PATH`, `/pf USER PATH`, `/call USER`, `/video USER`, `/accept`,
`/reject`, and `/quit`.

## LAN and firewall setup

Allow inbound TCP port **12345** on the server computer. Direct calls also
require UDP ports **6001–6002** for voice and **7001–7002** for video on the
calling devices. Calls use fixed demo ports and support one call per client at
a time. The server passes the peer's LAN address and media port; media is not
relayed by the server. Ensure devices are on a mutually reachable LAN and the
firewall permits those UDP ports. NAT traversal and internet calling are not
implemented.

The application has no account/password system and does not encrypt traffic.
Use it only on a trusted network; do not expose its ports to the public
internet. Usernames identify sessions but are not authentication credentials.

## Tests and telemetry

Run the automated checks from this directory:

```powershell
python -m unittest discover -s tests -v
python -m py_compile server.py client.py gui.py call.py video_call.py tests/test_ccp.py
```

The single consolidated `tests/test_ccp.py` module covers framing and partial
payload validation, three simultaneous clients, active-user synchronization
and reconnect, room/private isolation, legacy control messages, binary file
transfer and SHA-256 integrity, size and path safety, UDP sequence/loss
simulation, call signaling and media-process startup/teardown, and telemetry
CSV output. Real microphone/camera capture, firewall configuration, and
multi-device LAN reach must be verified on target hardware.
