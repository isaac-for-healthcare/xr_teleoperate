"""Sharpa command protocol over an operator-owned SSH Unix-socket forward."""

import math
import os
from pathlib import Path
import stat
import struct
import threading
import weakref

import zmq


_HEADER = struct.Struct("<4sBBH")
_POSITIONS = struct.Struct("<22f")
_SIDES = {"left": 0, "right": 1}


def _private_endpoint(path):
    name = os.fspath(path)
    if (not name.startswith("/") or any(part in ("", ".", "..") for part in name.split("/")[1:])
            or len(os.fsencode(name)) > 107 or "\0" in name):
        raise ValueError("Sharpa command socket must be an absolute Unix pathname")

    path = Path(name)
    uid = os.geteuid()
    for directory in reversed(path.parents):
        st = directory.lstat()
        if not stat.S_ISDIR(st.st_mode) or st.st_uid not in (0, uid):
            raise PermissionError(f"Untrusted Sharpa command socket directory: {directory}")
        # Sticky, root-owned system directories (e.g. /tmp) protect the next
        # owned entry. A private final directory is required in every case.
        if st.st_mode & 0o022 and not (st.st_uid == 0 and st.st_mode & stat.S_ISVTX):
            raise PermissionError(f"Writable Sharpa command socket ancestor: {directory}")
        if directory == path.parent and (st.st_uid != uid or stat.S_IMODE(st.st_mode) != 0o700):
            raise PermissionError(f"Sharpa command socket directory must be owner-private: {directory}")

    st = path.lstat()
    if (not stat.S_ISSOCK(st.st_mode) or st.st_uid != uid
            or stat.S_IMODE(st.st_mode) not in (0o600, 0o700)):
        raise PermissionError(f"Expected an owner-private Sharpa command socket: {path}")
    return f"ipc://{path}"


class SharpaCommandClient:
    """A synchronous client. A ping checks the enabled side without moving it."""

    def __init__(self, side, path=None, timeout_ms=300):
        if side not in _SIDES:
            raise ValueError(f"Unknown Sharpa hand side: {side!r}")
        if not isinstance(timeout_ms, int) or not 1 <= timeout_ms <= 60000:
            raise ValueError("Sharpa gateway timeout must be 1–60000 milliseconds")
        self._side = _SIDES[side]
        self._path = path if path is not None else os.environ.get(
            "SHARPA_COMMAND_SOCKET", f"/run/user/{os.geteuid()}/sharpa-command/command.sock"
        )
        self._timeout_ms = timeout_ms
        self._lock = threading.Lock()
        # A retargeting callback can use a different thread from the startup ping.
        # Each thread establishes its own REQ session and proves it with a ping.
        self._sockets = weakref.WeakKeyDictionary()
        self._closed = False

    def _open(self):
        endpoint = _private_endpoint(self._path)
        sock = zmq.Context.instance().socket(zmq.REQ)
        try:
            sock.setsockopt(zmq.LINGER, 0)
            sock.setsockopt(zmq.IMMEDIATE, 1)
            sock.setsockopt(zmq.RECONNECT_IVL, -1)
            sock.setsockopt(zmq.SNDTIMEO, self._timeout_ms)
            sock.setsockopt(zmq.RCVTIMEO, self._timeout_ms)
            sock.setsockopt(zmq.MAXMSGSIZE, 256)  # Also accommodates ZMTP handshake frames.
            sock.connect(endpoint)
            return sock
        except Exception:
            sock.close(0)
            raise

    def _exchange(self, sock, opcode, payload):
        count = 22 if opcode == 1 else 0
        sock.send(_HEADER.pack(b"SHC1", opcode, self._side, count) + payload)
        reply = sock.recv()
        if len(reply) != _HEADER.size or sock.getsockopt(zmq.RCVMORE):
            raise RuntimeError("Malformed Sharpa command gateway reply")
        magic, status, side, reserved = _HEADER.unpack(reply)
        if magic != b"SHR1" or side != self._side or reserved != 0 or status not in (0, 1):
            raise RuntimeError("Invalid Sharpa command gateway acknowledgement")
        if status:
            raise RuntimeError("Sharpa command gateway rejected the request")

    def _request(self, opcode, payload=b""):
        with self._lock:
            if self._closed:
                raise RuntimeError("Sharpa command client is closed")
            thread = threading.current_thread()
            sock = self._sockets.get(thread)
            fresh = sock is None
            if fresh:
                sock = self._open()
                self._sockets[thread] = sock
            try:
                if fresh and opcode != 0:
                    self._exchange(sock, 0, b"")
                self._exchange(sock, opcode, payload)
            except Exception as error:
                del self._sockets[thread]
                sock.close(0)
                if isinstance(error, zmq.Again):
                    raise TimeoutError("Sharpa gateway timed out; request outcome is unknown") from error
                raise

    def ping(self):
        self._request(0)

    def set_positions(self, positions_rad):
        values = tuple(float(x) for x in positions_rad)
        if len(values) != 22 or not all(math.isfinite(x) for x in values):
            raise ValueError("Sharpa positions must contain exactly 22 finite joint angles in radians")
        try:
            payload = _POSITIONS.pack(*values)
        except (OverflowError, struct.error) as error:
            raise ValueError("Sharpa position exceeds finite float32 range") from error
        self._request(1, payload)

    def close(self):
        with self._lock:
            self._closed = True
            for sock in self._sockets.values():
                sock.close(0)
            self._sockets.clear()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self.close()
