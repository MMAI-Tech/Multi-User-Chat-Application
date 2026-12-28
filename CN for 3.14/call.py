# call.py
# This is the VOICE call. The audio goes DIRECTLY between the two
# laptops (it does not go through the server).
#
# Two ways to run it:
#   1) By hand:      python call.py
#      (it asks you for the ports and the other person's IP)
#   2) Automatically: client.py starts it for you when you use /call
#      (it passes the port and IP as arguments, so you type nothing)
#
# Needs: pip install sounddevice
#


import socket
import threading
import sys
import sounddevice as sd

CHUNK = 1024
CHANNELS = 1
RATE = 44100


def voice_call(my_port, other_ip, other_port):
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    stop_event = threading.Event()
    try:
        sock.bind(("0.0.0.0", my_port))
        sock.settimeout(0.5)
        input_stream = sd.RawInputStream(
            samplerate=RATE, blocksize=CHUNK, channels=CHANNELS,
            dtype="int16")
        output_stream = sd.RawOutputStream(
            samplerate=RATE, blocksize=CHUNK, channels=CHANNELS,
            dtype="int16")
        input_stream.start()
        output_stream.start()

        def send_audio():
            while not stop_event.is_set():
                try:
                    data, _ = input_stream.read(CHUNK)
                    sock.sendto(data, (other_ip, other_port))
                except (OSError, sd.PortAudioError):
                    if not stop_event.is_set():
                        raise

        def receive_audio():
            while not stop_event.is_set():
                try:
                    data, _ = sock.recvfrom(CHUNK * 4)
                    output_stream.write(data)
                except socket.timeout:
                    continue
                except (OSError, sd.PortAudioError):
                    if not stop_event.is_set():
                        raise

        t1 = threading.Thread(target=send_audio, daemon=True)
        t1.start()
        t2 = threading.Thread(target=receive_audio, daemon=True)
        t2.start()

        print("Call connected. Press Enter to hang up.")
        input()
    finally:
        stop_event.set()
        if "input_stream" in locals():
            input_stream.stop()
            input_stream.close()
        if "output_stream" in locals():
            output_stream.stop()
            output_stream.close()
        sock.close()


if __name__ == "__main__":
    # If client.py started us, the values come in as arguments:
    #   python call.py MY_PORT OTHER_IP OTHER_PORT
    if len(sys.argv) == 4:
        my_port = int(sys.argv[1])
        other_ip = sys.argv[2]
        other_port = int(sys.argv[3])
    else:
        # Otherwise we ask for them (running by hand).
        my_port = int(input("My port (for example 6001): "))
        other_ip = input("Other person's IP: ")
        other_port = int(input("Other person's port (for example 6002): "))

    # Tip: use headphones so the speaker sound does not go back into the mic.
    voice_call(my_port, other_ip, other_port)
