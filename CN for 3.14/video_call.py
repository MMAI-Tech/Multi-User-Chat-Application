# video_call.py
# This is the VIDEO call. Like call.py, the video goes DIRECTLY
# between the two laptops (it does not go through the server).
#
# Two ways to run it:
#   1) By hand:       python video_call.py
#   2) Automatically: client.py or gui.py starts it when you use /video
#
# A camera picture is big, so we make each frame small before sending:
# grab a frame -> resize small -> compress to JPEG -> send over UDP.
#
# Needs: pip install opencv-python numpy

import socket
import threading
import sys
import cv2
import numpy as np

CAM_WIDTH = 320        # small picture so one frame fits in one packet
CAM_HEIGHT = 240
JPEG_QUALITY = 50      # lower number = smaller and faster
MAX_UDP = 65000        # a UDP packet cannot be bigger than about 65 KB


def video_call(my_port, other_ip, other_port):
    running = [True]   # a simple on/off flag both threads can see

    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind(("0.0.0.0", my_port))
    sock.settimeout(0.5)
    camera = cv2.VideoCapture(0)      # 0 means the default camera

    def watch_for_stop():
        if not sys.stdin:
            return
        while running[0]:
            if sys.stdin.readline().strip().lower() in ("q", "quit", "stop"):
                running[0] = False
                return

    threading.Thread(target=watch_for_stop, daemon=True).start()

    # Send my camera picture out.
    def send_video():
        while running[0]:
            ok, frame = camera.read()
            if not ok:
                continue
            frame = cv2.resize(frame, (CAM_WIDTH, CAM_HEIGHT))
            ok, buffer = cv2.imencode(".jpg", frame,
                                      [cv2.IMWRITE_JPEG_QUALITY, JPEG_QUALITY])
            data = buffer.tobytes()
            if len(data) < MAX_UDP:
                sock.sendto(data, (other_ip, other_port))

    thread = threading.Thread(target=send_video)
    thread.daemon = True
    thread.start()

    # Receive frames and show them (must run in the main thread).
    try:
        while running[0]:
            try:
                data, address = sock.recvfrom(MAX_UDP)
            except socket.timeout:
                data = None
            if data is not None:
                picture_array = np.frombuffer(data, dtype=np.uint8)
                frame = cv2.imdecode(picture_array, cv2.IMREAD_COLOR)
                if frame is not None:
                    cv2.imshow("Video call - press q to quit", frame)
            if cv2.waitKey(1) & 0xFF == ord("q"):
                running[0] = False
    finally:
        running[0] = False
        camera.release()
        cv2.destroyAllWindows()
        sock.close()


if __name__ == "__main__":
    # If a client started us, the values come in as arguments:
    #   python video_call.py MY_PORT OTHER_IP OTHER_PORT
    if len(sys.argv) == 4:
        my_port = int(sys.argv[1])
        other_ip = sys.argv[2]
        other_port = int(sys.argv[3])
    else:
        my_port = int(input("My video port (for example 7001): "))
        other_ip = input("Other person's IP: ")
        other_port = int(input("Other person's video port (for example 7002): "))

    video_call(my_port, other_ip, other_port)
