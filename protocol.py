"""Shared wire protocol for Co-op Hangman (CS 457).

Both ``server.py`` and ``client.py`` import this module so that the two
sides agree byte-for-byte on the format defined in
``protocol_blueprint.md`` (Sprint 1):

* Transport: TCP stream sockets.
* Serialization: UTF-8 JSON, exactly one object per frame.
* Framing: every frame ends with a single ``\\n`` (newline delimited).
* Max frame size: 4096 bytes including the ``\\n``.
* Every message carries the envelope fields ``type`` and ``v`` (version).

TCP is a byte stream, so one ``recv()`` can return half a message, or
several messages glued together. ``LineFramer`` buffers raw bytes and only
hands back complete frames, which is what makes the framing reliable.
"""

from __future__ import annotations

import argparse
import json
import re
import string

# ---------------------------------------------------------------------------
# Protocol constants (Sprint 1, section 1)
# ---------------------------------------------------------------------------
PROTOCOL_VERSION = 1
DEFAULT_PORT = 5050
MAX_FRAME = 4096            # bytes, including the trailing newline
ENCODING = "utf-8"
DELIMITER = b"\n"

# Game rules (Sprint 1, "Game rules")
MAX_STRIKES = 6
TURN_TIMEOUT = 30           # seconds per turn
REMATCH_TIMEOUT = 30        # seconds to vote for a rematch
GRACE_PERIOD = 60           # seconds a dropped player's seat is held (Sprint 5)

# Port range accepted on the command line (rubric: 1024-65535)
MIN_PORT = 1024
MAX_PORT = 65535

# Usernames: 1-16 characters, letters, digits, underscore or hyphen.
USERNAME_RE = re.compile(r"^[A-Za-z0-9_-]{1,16}$")
# Session tokens: 32 lowercase hex characters from secrets.token_hex(16).
TOKEN_RE = re.compile(r"^[0-9a-f]{32}$")
LETTERS = frozenset(string.ascii_lowercase)

# ---------------------------------------------------------------------------
# Message types (Sprint 1, section 4)
# ---------------------------------------------------------------------------
JOIN = "JOIN"
WELCOME = "WELCOME"
LOBBY_WAIT = "LOBBY_WAIT"
GAME_START = "GAME_START"
GUESS = "GUESS"
STATE_UPDATE = "STATE_UPDATE"
GAME_OVER = "GAME_OVER"
REMATCH = "REMATCH"
ERROR = "ERROR"
PING = "PING"
PONG = "PONG"
DISCONNECT = "DISCONNECT"
# Sprint 5: stateful reconnection
STATE_RESUME = "STATE_RESUME"     # server -> returning player: full snapshot
PLAYER_STATUS = "PLAYER_STATUS"   # server -> others: teammate dropped/back

ALL_TYPES = frozenset({
    JOIN, WELCOME, LOBBY_WAIT, GAME_START, GUESS, STATE_UPDATE,
    GAME_OVER, REMATCH, ERROR, PING, PONG, DISCONNECT,
    STATE_RESUME, PLAYER_STATUS,
})
CLIENT_TO_SERVER = frozenset({JOIN, GUESS, REMATCH, PING, PONG, DISCONNECT})

# ERROR codes (Sprint 1, section 4.8) and whether each one is fatal.
ERROR_FATAL = {
    "LOBBY_FULL": True,
    "USERNAME_TAKEN": True,
    "INVALID_USERNAME": True,
    "NOT_YOUR_TURN": False,
    "INVALID_GUESS": False,
    "ALREADY_GUESSED": False,
    "WRONG_STATE": False,
    "BAD_MESSAGE": False,
    "UNKNOWN_TYPE": False,
    "UNSUPPORTED_VERSION": True,
    "FRAME_TOO_LARGE": True,
    # Sprint 5: a JOIN named a held seat but had no valid session token.
    "RESUME_REJECTED": True,
}


class ProtocolError(Exception):
    """A received frame breaks the protocol; ``code`` is an ERROR code."""

    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code
        self.message = message


class FrameTooLarge(ProtocolError):
    """No newline was found within ``MAX_FRAME`` bytes."""

    def __init__(self, limit: int = MAX_FRAME):
        super().__init__(
            "FRAME_TOO_LARGE", f"no newline within {limit} bytes")


# ---------------------------------------------------------------------------
# Serialization
# ---------------------------------------------------------------------------
def encode(msg_type: str, **fields) -> bytes:
    """Serialize one message into a newline-terminated UTF-8 JSON frame.

    >>> encode("PING")
    b'{"type":"PING","v":1}\\n'
    """
    message = {"type": msg_type, "v": PROTOCOL_VERSION}
    message.update(fields)
    # Compact separators keep frames small; ensure_ascii escapes any
    # non-ASCII text, so a JSON body can never contain a raw newline byte.
    frame = json.dumps(message, separators=(",", ":")).encode(ENCODING)
    frame += DELIMITER
    if len(frame) > MAX_FRAME:
        raise ValueError(f"{msg_type} frame is {len(frame)} bytes, "
                         f"over the {MAX_FRAME}-byte limit")
    return frame


def decode(line: bytes) -> dict:
    """Parse one frame (without its newline) and check the envelope.

    Raises ``ProtocolError`` with the matching Sprint 1 ERROR code when
    the frame is not valid UTF-8 JSON, has a bad envelope, uses another
    protocol version, or names an undefined message type.
    """
    try:
        message = json.loads(line.decode(ENCODING))
    except UnicodeDecodeError:
        raise ProtocolError("BAD_MESSAGE", "frame is not valid UTF-8")
    except ValueError:
        raise ProtocolError("BAD_MESSAGE", "frame is not valid JSON")

    if not isinstance(message, dict):
        raise ProtocolError("BAD_MESSAGE", "frame must be a JSON object")

    version = message.get("v")
    if not is_int(version):
        raise ProtocolError("BAD_MESSAGE", "missing integer field 'v'")
    if version != PROTOCOL_VERSION:
        raise ProtocolError(
            "UNSUPPORTED_VERSION",
            f"protocol version {version} is not supported "
            f"(expected {PROTOCOL_VERSION})")

    msg_type = message.get("type")
    if not isinstance(msg_type, str):
        raise ProtocolError("BAD_MESSAGE", "missing string field 'type'")
    if msg_type not in ALL_TYPES:
        raise ProtocolError("UNKNOWN_TYPE",
                            f"message type '{msg_type}' is not defined")
    return message


# ---------------------------------------------------------------------------
# Stream framing
# ---------------------------------------------------------------------------
class LineFramer:
    """Reassemble newline-delimited frames from arbitrary TCP chunks.

    Usage::

        framer.feed(sock.recv(4096))
        while (line := framer.next_frame()) is not None:
            handle(decode(line))

    ``feed`` may be given any number of bytes: a fragment of a frame,
    exactly one frame, or several frames at once. Bytes after the last
    newline stay buffered until the rest of that frame arrives.
    """

    def __init__(self, max_frame: int = MAX_FRAME):
        self.max_frame = max_frame
        self.buffer = bytearray()

    def feed(self, data: bytes) -> None:
        """Append bytes just received from the socket."""
        self.buffer += data

    def next_frame(self) -> bytes | None:
        """Return the next complete frame, or None if none is buffered yet.

        Raises ``FrameTooLarge`` if a frame exceeds ``max_frame`` bytes.
        """
        index = self.buffer.find(DELIMITER)
        if index == -1:
            # Still no newline: refuse to buffer an unbounded frame.
            if len(self.buffer) >= self.max_frame:
                raise FrameTooLarge(self.max_frame)
            return None
        if index + 1 > self.max_frame:
            raise FrameTooLarge(self.max_frame)
        line = bytes(self.buffer[:index])
        del self.buffer[:index + 1]
        # Tolerate CRLF line endings (handy when testing with telnet / nc).
        return line[:-1] if line.endswith(b"\r") else line


# ---------------------------------------------------------------------------
# Validation helpers shared by client and server
# ---------------------------------------------------------------------------
def is_int(value) -> bool:
    """True for a JSON integer (``bool`` is excluded on purpose)."""
    return isinstance(value, int) and not isinstance(value, bool)


def valid_username(name) -> bool:
    """Usernames are 1-16 letters, digits, '_' or '-'."""
    return isinstance(name, str) and bool(USERNAME_RE.match(name))


def valid_token(token) -> bool:
    """Session tokens are 32 lowercase hex characters."""
    return isinstance(token, str) and bool(TOKEN_RE.match(token))


def is_letters(text: str) -> bool:
    """True if ``text`` is non-empty and only lowercase a-z."""
    return bool(text) and all(ch in LETTERS for ch in text)


def port_type(text: str) -> int:
    """argparse ``type=`` callback: a TCP port between 1024 and 65535."""
    try:
        port = int(text)
    except ValueError:
        raise argparse.ArgumentTypeError(
            f"invalid port '{text}': must be a whole number "
            f"between {MIN_PORT} and {MAX_PORT}")
    if not MIN_PORT <= port <= MAX_PORT:
        raise argparse.ArgumentTypeError(
            f"invalid port {port}: must be between {MIN_PORT} and "
            f"{MAX_PORT} (ports below {MIN_PORT} are reserved)")
    return port
