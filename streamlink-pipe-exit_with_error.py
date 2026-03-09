#!/usr/bin/env python3
"""
Pipe streamlink output to ffmpeg.
Exits if no data is received for 10 seconds.
"""

import subprocess
import threading
import sys

TIMEOUT = 10  # seconds
CHUNK_SIZE = 65536  # 64KB

STREAMLINK_CMD = ["streamlink", "--stdout", "URL", "best"]
FFMPEG_CMD = [
    "ffmpeg",
    "-i", "pipe:0",
    "-c", "copy",
    "-f", "null", "-"
]

FFMPEG_CMD = [
    "ffplay",
    "-"
]

def main():
    if len(sys.argv) == 1 or sys.argv[1] in ("-h", "--help"):
        print(
            "Usage: streamlink_pipe.py <streamlink args...>\n"
            "\n"
            "Pipes streamlink stdout to ffmpeg. Exits if no data is received for\n"
            f"{TIMEOUT} seconds.\n"
            "\n"
            "Examples:\n"
            "  streamlink_pipe.py https://twitch.tv/channel best\n"
            "  streamlink_pipe.py --http-header 'Authorization=Bearer TOKEN' https://twitch.tv/channel best\n"
            "\n"
            "If no args are given, runs the default STREAMLINK_CMD defined in the script.\n"
            "\n"
            "ffmpeg command used:\n"
            f"  {' '.join(FFMPEG_CMD)}\n"
            "(Edit FFMPEG_CMD in the script to change output.)",
            file=sys.stderr,
        )
        sys.exit(0)

    streamlink_cmd = sys.argv[1:] if len(sys.argv) > 1 else STREAMLINK_CMD

    print(f"Starting streamlink: {' '.join(streamlink_cmd)}", file=sys.stderr)
    streamlink = subprocess.Popen(
        streamlink_cmd,
        stdout=subprocess.PIPE,
        stderr=sys.stderr,
    )

    print(f"Starting ffmpeg: {' '.join(FFMPEG_CMD)}", file=sys.stderr)
    ffmpeg = subprocess.Popen(
        FFMPEG_CMD,
        stdin=subprocess.PIPE,
        stdout=sys.stderr,
        stderr=sys.stderr,
    )

    data_event = threading.Event()
    stop_event = threading.Event()

    def terminate(reason):
        if stop_event.is_set():
            return
        print(reason, file=sys.stderr)
        stop_event.set()
        # Kill streamlink to unblock pipe_data's blocking read()
        if streamlink.poll() is None:
            streamlink.kill()

    def pipe_data():
        try:
            while True:
                chunk = streamlink.stdout.read(CHUNK_SIZE)
                if not chunk:
                    terminate("Streamlink stdout closed.")
                    break
                if stop_event.is_set():
                    break
                data_event.set()
                ffmpeg.stdin.write(chunk)
                ffmpeg.stdin.flush()
        except BrokenPipeError:
            terminate("ffmpeg pipe broken.")
        except Exception as e:
            terminate(f"Pipe error: {e}")
        finally:
            try:
                ffmpeg.stdin.close()
            except Exception:
                pass

    def watchdog():
        while not stop_event.is_set():
            data_event.clear()
            if not data_event.wait(timeout=TIMEOUT):
                terminate(f"No data received for {TIMEOUT} seconds. Terminating.")
                break

    pipe_thread = threading.Thread(target=pipe_data, daemon=True)
    watchdog_thread = threading.Thread(target=watchdog, daemon=True)

    pipe_thread.start()
    watchdog_thread.start()

    pipe_thread.join()

    # ffmpeg: stdin already closed by pipe_data; terminate then kill if needed
    if ffmpeg.poll() is None:
        ffmpeg.terminate()
        try:
            ffmpeg.wait(timeout=3)
        except subprocess.TimeoutExpired:
            ffmpeg.kill()

    streamlink.wait()

    sys.exit(streamlink.returncode or 0)


if __name__ == "__main__":
    main()
