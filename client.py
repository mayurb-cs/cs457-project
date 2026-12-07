#!/usr/bin/env python3
"""Co-op Hangman command-line client (CS 457 Sprints 3-5).

Usage:
    python3 client.py -h
    python3 client.py -i server.mayur.edu -p 5050
    python3 client.py -i localhost -p 5050 -u alice

Reconnecting (Sprint 5): the server's WELCOME carries a secret session
token, which the client saves to ``.hangman_<username>.session`` in the
current directory. If the connection drops mid-game (Ctrl+C, closed
terminal, network outage), run the same command again with the same
username within the server's grace period (default 60 s). The client
sends the saved token in JOIN, the server replies with STATE_RESUME, and
the game continues with the same board, strikes, scores and turn.
``/quit`` is a deliberate leave: it sends DISCONNECT and deletes the token.

The server hostname is resolved through DNS with socket.gethostbyname();
no IP address is hard-coded. If resolution fails, the client prints a
friendly message and exits with status 1 instead of a traceback.

Structure: two small daemon threads only *read* (one from the TCP socket,
one from the keyboard) and put what they read on a queue. The main thread
takes events off that queue one at a time and runs the client FSM from
``fsm_specification.md`` (Sprint 1, section 2), so all client state is
owned by a single thread:

    INIT -> CONNECTING -> LOBBY -> GAME_START -> WAITING <-> MY_TURN
         -> GAME_OVER -> (REMATCH_WAIT -> GAME_START | LOBBY | exit)
"""

from __future__ import annotations

import argparse
import json
import os
import queue
import socket
import struct
import sys
import threading
import time

import protocol as proto

CONNECT_TIMEOUT = 5.0      # seconds to wait for the TCP handshake
HEARTBEAT_INTERVAL = 10.0  # send PING this often (server drops at 45 s)
SERVER_SILENCE = 45.0      # no bytes for this long = connection lost
RECV_SIZE = 4096

# Hangman drawings for 0..6 strikes.
GALLOWS = [
    ["  +---+  ", "  |   |  ", "      |  ", "      |  ",
     "      |  ", "      |  ", "========="],
    ["  +---+  ", "  |   |  ", "  O   |  ", "      |  ",
     "      |  ", "      |  ", "========="],
    ["  +---+  ", "  |   |  ", "  O   |  ", "  |   |  ",
     "      |  ", "      |  ", "========="],
    ["  +---+  ", "  |   |  ", "  O   |  ", " /|   |  ",
     "      |  ", "      |  ", "========="],
    ["  +---+  ", "  |   |  ", "  O   |  ", " /|\\  |  ",
     "      |  ", "      |  ", "========="],
    ["  +---+  ", "  |   |  ", "  O   |  ", " /|\\  |  ",
     " /    |  ", "      |  ", "========="],
    ["  +---+  ", "  |   |  ", "  O   |  ", " /|\\  |  ",
     " / \\  |  ", "      |  ", "========="],
]
RULE = "=" * 60
THIN_RULE = "-" * 60


class ClientState:
    """Client FSM states (Sprint 1, section 2)."""

    INIT = "INIT"
    CONNECTING = "CONNECTING"
    LOBBY = "LOBBY"
    GAME_START = "GAME_START"
    WAITING = "WAITING"
    MY_TURN = "MY_TURN"
    GAME_OVER = "GAME_OVER"
    REMATCH_WAIT = "REMATCH_WAIT"
    PAUSED = "PAUSED"          # Sprint 5: teammate dropped, seat is held


def say(text: str = "") -> None:
    """Print a line immediately (stdout may be piped into a log file)."""
    print(text, flush=True)


# ---------------------------------------------------------------------------
# Command line and DNS
# ---------------------------------------------------------------------------
def username_type(text: str) -> str:
    if not proto.valid_username(text):
        raise argparse.ArgumentTypeError(
            f"invalid username '{text}': use 1-16 letters, digits, "
            f"'_' or '-'")
    return text


def parse_args(argv=None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="client.py",
        description="Co-op Hangman client (CS 457). Connects to the game "
                    "server over TCP; the hostname is resolved via DNS.",
        epilog="examples:\n"
               "  python3 client.py -i server.mayur.edu -p 5050\n"
               "  python3 client.py -i localhost -p 5050 -u alice\n\n"
               "reconnecting: if you drop mid-game (Ctrl+C, closed window,\n"
               "network loss), run the same command with the same -u name\n"
               "within the grace period to resume the game.\n\n"
               "in-game commands: /help  /board  /quit (leave for good)",
        formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument(
        "-i", "--host", dest="hostname", required=True,
        metavar="SERVER_HOSTNAME_OR_IP",
        help="server DNS hostname (e.g. server.mayur.edu) or IP address")
    parser.add_argument(
        "-p", "--port", required=True, type=proto.port_type,
        metavar="PORT",
        help=f"server TCP port ({proto.MIN_PORT}-{proto.MAX_PORT}, "
             f"project default {proto.DEFAULT_PORT})")
    parser.add_argument(
        "-u", "--username", type=username_type,
        help="player name, 1-16 characters (asked for if omitted)")
    parser.add_argument(
        "-v", "--verbose", action="store_true",
        help="also print every raw protocol frame sent and received")
    parser.add_argument(
        "--no-resume", action="store_true",
        help="ignore any saved session token and join as a new player")
    return parser.parse_args(argv)


# ---------------------------------------------------------------------------
# Session token storage (Sprint 5 reconnection)
# ---------------------------------------------------------------------------
class SessionStore:
    """Keeps the server-issued session token in a small JSON file.

    The token proves to the server that a new connection belongs to the
    player who held the seat, so a stranger using the same username can't
    take it. The file is tied to one server address and port.
    """

    def __init__(self, username: str, server_ip: str, port: int):
        self.path = f".hangman_{username.lower()}.session"
        self.server = f"{server_ip}:{port}"

    def load(self) -> str | None:
        try:
            with open(self.path, encoding="utf-8") as handle:
                data = json.load(handle)
        except (OSError, ValueError):
            return None
        if not isinstance(data, dict) or data.get("server") != self.server:
            return None
        token = data.get("session_token")
        return token if proto.valid_token(token) else None

    def save(self, token) -> None:
        if not proto.valid_token(token):
            return
        try:
            # 0o600: only this user can read the token.
            fd = os.open(self.path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC,
                         0o600)
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                json.dump({"server": self.server,
                           "session_token": token}, handle)
        except OSError as exc:
            say(f"[!] Could not save session token ({exc.strerror}); "
                f"reconnecting will not be possible.")

    def clear(self) -> None:
        try:
            os.remove(self.path)
        except OSError:
            pass


def resolve_server(hostname: str) -> str:
    """Resolve ``hostname`` to an IPv4 address via DNS, or exit(1)."""
    try:
        return socket.gethostbyname(hostname)
    except socket.gaierror:
        # Name does not exist, or the DNS server could not be reached.
        say(f"[ERROR] Unable to resolve DNS hostname '{hostname}'.")
        say("Please check your Cisco router DNS configuration "
            "('ip dns server' / 'ip host') or verify domain spelling.")
        sys.exit(1)
    except UnicodeError:
        # e.g. an empty label ("server..edu") or a label over 63 chars.
        say(f"[ERROR] '{hostname}' is not a valid DNS hostname.")
        say("Please verify the domain spelling (for example "
            "server.mayur.edu).")
        sys.exit(1)


def connect_to_server(hostname: str, ip: str, port: int) -> socket.socket:
    """Open the TCP connection, or print why it failed and exit(1)."""
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.settimeout(CONNECT_TIMEOUT)
    target = f"{hostname} ({ip}) port {port}"
    try:
        sock.connect((ip, port))
    except ConnectionRefusedError:
        say(f"[ERROR] Connection refused by {target}.")
        say("Is server.py running and listening on that port?")
    except socket.timeout:
        say(f"[ERROR] Timed out after {CONNECT_TIMEOUT:g}s connecting to "
            f"{target}.")
        say("Check routing and that no firewall blocks the port.")
    except OSError as exc:
        say(f"[ERROR] Could not connect to {target}: "
            f"{exc.strerror or exc}.")
    else:
        sock.settimeout(None)      # blocking reads in the reader thread
        return sock
    sock.close()
    sys.exit(1)


def ask_username() -> str:
    """Prompt until the user types a valid username."""
    while True:
        try:
            name = input("Enter a username (1-16 letters/digits): ").strip()
        except (EOFError, KeyboardInterrupt):
            say()
            sys.exit(0)
        if proto.valid_username(name):
            return name
        say("  Usernames are 1-16 characters: letters, digits, '_' or '-'.")


# ---------------------------------------------------------------------------
# The client application
# ---------------------------------------------------------------------------
class HangmanClient:
    """Runs the client FSM; every method here runs on the main thread."""

    def __init__(self, sock: socket.socket, username: str,
                 verbose: bool = False, store: SessionStore | None = None,
                 resume_token: str | None = None):
        self.sock = sock
        self.username = username
        self.verbose = verbose
        self.store = store
        self.resume_token = resume_token
        self.events: queue.Queue = queue.Queue()
        self.state = ClientState.CONNECTING
        self.done = False
        self.exit_code = 0

        self.player_id: int | None = None
        self.names: dict = {}           # player_id -> username
        self.round = 0
        self.word_length = 0
        self.max_strikes = proto.MAX_STRIKES
        self.turn_timeout = proto.TURN_TIMEOUT
        self.board: dict | None = None  # last STATE_UPDATE
        self.scoreboard: dict | None = None
        self.seq = 0                    # GUESS sequence counter
        self.pending_seq: int | None = None

        now = time.monotonic()
        self.last_sent = now
        self.last_recv = now

    # ----------------------------------------------------- reader threads
    def network_reader(self) -> None:
        """Thread: read TCP bytes, split frames, queue decoded messages."""
        framer = proto.LineFramer()
        try:
            while True:
                data = self.sock.recv(RECV_SIZE)
                if not data:
                    self.events.put(("closed", "the server closed the "
                                               "connection"))
                    return
                framer.feed(data)
                while (line := framer.next_frame()) is not None:
                    try:
                        self.events.put(("msg", proto.decode(line)))
                    except proto.ProtocolError as exc:
                        self.events.put(("bad", exc.message))
        except proto.FrameTooLarge:
            self.events.put(("closed", "the server sent an oversized frame"))
        except OSError as exc:
            self.events.put(("closed", f"connection error: "
                                       f"{exc.strerror or exc}"))

    def keyboard_reader(self) -> None:
        """Thread: read lines typed by the user and queue them.

        ``os.read`` on the raw file descriptor is used instead of
        ``sys.stdin`` so this blocked thread never holds a Python I/O
        lock while the program is exiting.
        """
        pending = b""
        fd = sys.stdin.fileno()
        while True:
            try:
                chunk = os.read(fd, 1024)
            except OSError:
                chunk = b""
            if not chunk:
                self.events.put(("eof", None))
                return
            pending += chunk
            while b"\n" in pending:
                raw, pending = pending.split(b"\n", 1)
                self.events.put(("line", raw.decode("utf-8", "replace")
                                 .strip()))

    # ----------------------------------------------------------- main loop
    def run(self) -> int:
        threading.Thread(target=self.network_reader, daemon=True).start()
        threading.Thread(target=self.keyboard_reader, daemon=True).start()
        if self.resume_token:
            say(f"[*] Connected. Found a saved session for "
                f"'{self.username}', asking the server to resume it...")
            self.send(proto.JOIN, username=self.username,
                      session_token=self.resume_token)
        else:
            say(f"[*] Connected. Joining as '{self.username}'...")
            self.send(proto.JOIN, username=self.username)

        while not self.done:
            try:
                kind, payload = self.events.get(timeout=1.0)
            except queue.Empty:
                kind, payload = None, None
            if kind == "msg":
                self.last_recv = time.monotonic()
                self.on_message(payload)
            elif kind == "line":
                self.on_line(payload)
            elif kind == "bad":
                say(f"[!] Ignored a malformed frame from the server "
                    f"({payload}).")
            elif kind == "closed":
                self.lost(payload)
            elif kind == "eof":
                self.quit("input closed")
            self.heartbeat()
        self.close_socket()
        return self.exit_code

    def heartbeat(self) -> None:
        """Keep the connection alive and notice a silent server."""
        if self.done:
            return
        now = time.monotonic()
        if now - self.last_recv > SERVER_SILENCE:
            return self.lost(f"no reply from the server for "
                             f"{SERVER_SILENCE:g}s")
        if now - self.last_sent >= HEARTBEAT_INTERVAL:
            self.send(proto.PING)

    def set_state(self, new_state: str) -> None:
        if self.verbose and new_state != self.state:
            say(f"    [FSM] {self.state} -> {new_state}")
        self.state = new_state

    # -------------------------------------------------------- sending
    def send(self, msg_type: str, **fields) -> bool:
        frame = proto.encode(msg_type, **fields)
        if self.verbose and msg_type not in (proto.PING, proto.PONG):
            say(f"    [TX] {frame.decode().rstrip()}")
        try:
            self.sock.sendall(frame)
        except OSError as exc:
            self.lost(f"send failed: {exc.strerror or exc}")
            return False
        self.last_sent = time.monotonic()
        return True

    def quit(self, why: str = "") -> None:
        """Leave politely: DISCONNECT QUIT, then exit with status 0."""
        if self.done:
            return
        self.send(proto.DISCONNECT, reason="QUIT")
        if self.store:
            self.store.clear()          # a deliberate leave gives up the seat
        say(f"[*] Left the game{f' ({why})' if why else ''}. Goodbye!")
        self.done = True

    def abort(self) -> None:
        """Ctrl+C: drop the connection abruptly, *without* DISCONNECT.

        This simulates a crash or network failure. SO_LINGER with a zero
        timeout makes close() send a TCP RST instead of a FIN, so the
        server sees ConnectionResetError. The saved session token is kept
        so the player can re-run client.py and resume.
        """
        self.done = True
        say("\n[!] Interrupted: dropping the connection without QUIT.")
        try:
            self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER,
                                 struct.pack("ii", 1, 0))
        except OSError:
            pass
        self.sock.close()
        self.print_resume_hint()

    def lost(self, why: str) -> None:
        """Connection is gone: back to INIT, i.e. exit with status 1."""
        if self.done:
            return
        say(f"\n[!] Connection lost: {why}.")
        self.print_resume_hint()
        self.set_state(ClientState.INIT)
        self.exit_code = 1
        self.done = True

    def print_resume_hint(self) -> None:
        """Only mid-round drops are resumable, so only hint then."""
        in_round = self.state in (ClientState.GAME_START, ClientState.WAITING,
                                  ClientState.MY_TURN, ClientState.PAUSED)
        if self.store and self.player_id is not None and in_round:
            say(f"[*] Your seat is held by the server for a short grace "
                f"period. Re-run client.py with -u {self.username} to "
                f"resume.")

    def close_socket(self) -> None:
        try:
            self.sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        self.sock.close()

    # ---------------------------------------------- server -> client
    def on_message(self, msg: dict) -> None:
        msg_type = msg["type"]
        if self.verbose and msg_type not in (proto.PING, proto.PONG):
            say(f"    [RX] {msg}")
        handler = {
            proto.WELCOME: self.on_welcome,
            proto.LOBBY_WAIT: self.on_lobby_wait,
            proto.GAME_START: self.on_game_start,
            proto.STATE_UPDATE: self.on_state_update,
            proto.GAME_OVER: self.on_game_over,
            proto.ERROR: self.on_error,
            proto.DISCONNECT: self.on_disconnect,
            proto.STATE_RESUME: self.on_state_resume,
            proto.PLAYER_STATUS: self.on_player_status,
            proto.PING: lambda m: self.send(proto.PONG),
            proto.PONG: lambda m: None,
        }.get(msg_type)
        if handler is None:
            say(f"[!] Unexpected {msg_type} from the server, ignored.")
            return
        try:
            handler(msg)
        except (KeyError, TypeError, ValueError) as exc:
            say(f"[!] Malformed {msg_type} from the server ignored "
                f"({exc!r}).")

    def on_welcome(self, msg: dict) -> None:
        self.player_id = msg["player_id"]
        self.username = msg["username"]
        if self.store:
            self.store.save(msg.get("session_token"))
        self.set_state(ClientState.LOBBY)
        if self.resume_token:
            say("[*] No game was waiting for you (it may have ended), so "
                "you joined as a new player.")
            self.resume_token = None
        say(f"[+] Welcome, {self.username}! You are Player "
            f"{self.player_id}.")

    def on_state_resume(self, msg: dict) -> None:
        """Sprint 5: the server re-attached us to our held seat."""
        self.player_id = msg["player_id"]
        self.username = msg["username"]
        if self.store:
            self.store.save(msg.get("session_token"))
        self.resume_token = None
        self.round = msg["round"]
        self.word_length = msg["word_length"]
        self.max_strikes = msg["max_strikes"]
        self.turn_timeout = msg["turn_timeout"]
        self.names = {p["id"]: p["username"] for p in msg["players"]}
        self.scoreboard = msg.get("scoreboard")
        self.board = {key: msg[key] for key in (
            "masked", "guessed", "wrong", "strikes", "turn_count",
            "current_turn", "last_move")}
        self.pending_seq = None
        say()
        say(RULE)
        say(f"  STATE_RESUME: welcome back, {self.username}! You are "
            f"Player {self.player_id} again.")
        say(f"  Round {self.round} restored: {self.board['strikes']}/"
            f"{self.max_strikes} strikes, {self.board['turn_count']} turns "
            f"used, Player {self.board['current_turn']} to move.")
        if self.scoreboard:
            say("  " + self.score_line(self.scoreboard))
        say(RULE)
        if msg.get("paused"):
            # No STATE_UPDATE follows until everyone is back, so draw now.
            self.draw_board()
            self.set_state(ClientState.PAUSED)
            say(f"  Game paused: waiting for "
                f"{', '.join(msg.get('waiting_for') or ['your teammate'])} "
                f"to reconnect...")
        else:
            # The server sends a STATE_UPDATE right after this message,
            # which draws the board and starts the turn.
            self.set_state(ClientState.WAITING)

    def on_player_status(self, msg: dict) -> None:
        """Sprint 5: the teammate dropped or came back."""
        name = msg.get("username") or f"Player {msg.get('player_id')}"
        if msg["status"] == "DISCONNECTED":
            self.pending_seq = None
            self.set_state(ClientState.PAUSED)
            say(f"\n[!] {name} disconnected ({msg.get('reason')}). Game "
                f"paused; the server is holding their seat and the board "
                f"for {msg.get('grace_seconds')}s.")
        elif msg["status"] == "RECONNECTED":
            say(f"\n[+] {name} reconnected! Resuming the game...")

    def on_lobby_wait(self, msg: dict) -> None:
        self.set_state(ClientState.LOBBY)
        players = ", ".join(msg["players"]) or "(nobody)"
        needed = msg["needed"]
        if needed:
            say(f"[LOBBY] Players: {players}. Waiting for {needed} more "
                f"player{'s' if needed != 1 else ''} to join...")
        else:
            say(f"[LOBBY] Players: {players}. Lobby full, starting!")

    def on_game_start(self, msg: dict) -> None:
        self.set_state(ClientState.GAME_START)
        self.round = msg["round"]
        self.word_length = msg["word_length"]
        self.max_strikes = msg["max_strikes"]
        self.turn_timeout = msg["turn_timeout"]
        self.names = {p["id"]: p["username"] for p in msg["players"]}
        self.scoreboard = msg.get("scoreboard")
        self.board = None
        self.pending_seq = None
        say()
        say(RULE)
        say(f"  ROUND {self.round}  |  {self.word_length}-letter word  |  "
            f"{self.max_strikes} shared strikes  |  "
            f"{self.turn_timeout}s per turn")
        say("  Team: " + "  &  ".join(
            f"P{pid} {name}{' (you)' if pid == self.player_id else ''}"
            for pid, name in sorted(self.names.items())))
        first = msg["first_turn"]
        say(f"  {self.who(first)} "
            f"{'guess' if first == self.player_id else 'guesses'} first.")
        if self.scoreboard and self.scoreboard.get("rounds_played"):
            say("  " + self.score_line(self.scoreboard))
        say(RULE)
        # Client FSM: GAME_START -> WAITING once the board is drawn.
        self.set_state(ClientState.WAITING)

    def on_state_update(self, msg: dict) -> None:
        self.board = msg
        self.pending_seq = None
        move = msg.get("last_move")
        if move:
            say(self.describe_move(move))
        self.draw_board()
        if msg["current_turn"] == self.player_id:
            self.set_state(ClientState.MY_TURN)
            self.prompt_turn()
        else:
            self.set_state(ClientState.WAITING)
            say(f"  ... Waiting for Player {msg['current_turn']} "
                f"({self.names.get(msg['current_turn'], '?')}) "
                f"to guess ...")

    def on_game_over(self, msg: dict) -> None:
        self.set_state(ClientState.GAME_OVER)
        self.pending_seq = None
        result, reason = msg["result"], msg["reason"]
        say()
        say(RULE)
        if result == "WIN":
            solver = msg.get("solved_by")
            how = ("guessed the whole word" if reason == "WORD_GUESSED"
                   else "revealed the last letter")
            say(f"  *** YOU WIN! ***  {self.who(solver)} {how}.")
        elif result == "LOSE":
            say(f"  --- YOU LOSE ---  {msg['strikes']} strikes used up.")
            say("\n".join("  " + row for row in GALLOWS[-1]))
        else:
            left = "quit" if reason == "PLAYER_QUIT" else "disconnected"
            say(f"  Round aborted: your teammate {left}.")
        say(f"  The word was: {msg['word'].upper()}")
        say(f"  Turns used: {msg['turn_count']}   Strikes: "
            f"{msg['strikes']}/{self.max_strikes}")
        self.scoreboard = msg.get("scoreboard")
        if self.scoreboard:
            say("  " + self.score_line(self.scoreboard))
        say(RULE)
        if msg["rematch_timeout"] > 0:
            say(f"Play again? Type 'r' for a rematch or 'q' to quit "
                f"({msg['rematch_timeout']}s to decide).")
            self.show_prompt("rematch> ")
        else:
            say("[*] Returning to the lobby...")

    def on_error(self, msg: dict) -> None:
        code, text = msg["code"], msg["message"]
        say(f"[SERVER] {code}: {text}")
        if msg.get("fatal"):
            if code == "RESUME_REJECTED" and self.store:
                self.store.clear()      # the saved token is no good
            if self.state == ClientState.CONNECTING:
                say("[!] The server refused to let you join.")
            self.set_state(ClientState.INIT)
            self.exit_code = 1
            self.done = True
            return
        # MY_TURN -> MY_TURN: the server rejected our guess, try again.
        if (code in ("INVALID_GUESS", "ALREADY_GUESSED")
                and msg.get("ref_seq") == self.pending_seq
                and self.state == ClientState.WAITING):
            self.pending_seq = None
            self.set_state(ClientState.MY_TURN)
            self.show_prompt("Your guess> ")

    def on_disconnect(self, msg: dict) -> None:
        reason = msg.get("reason")
        if reason == "SERVER_SHUTDOWN":
            if self.store:
                self.store.clear()      # the game is gone with the server
            say("\n[!] The server is shutting down. Goodbye!")
        elif reason == "IDLE":
            say("\n[!] Disconnected by the server for being idle.")
        else:
            say(f"\n[!] Disconnected by the server ({reason}).")
        self.set_state(ClientState.INIT)
        self.exit_code = 0 if reason == "SERVER_SHUTDOWN" else 1
        self.done = True

    # ------------------------------------------------- keyboard input
    def on_line(self, text: str) -> None:
        command = text.lower()
        if command in ("/quit", "/exit"):
            return self.quit()
        if command == "/help":
            return self.show_help()
        if command == "/board":
            if self.board:
                self.draw_board()
            else:
                say("  No board yet.")
            return self.reprompt()

        if self.state == ClientState.MY_TURN:
            self.submit_guess(command)
        elif self.state == ClientState.GAME_OVER:
            if command in ("r", "rematch", "y", "yes"):
                if self.send(proto.REMATCH):
                    self.set_state(ClientState.REMATCH_WAIT)
                    say("[*] Rematch vote sent. Waiting for your "
                        "teammate...")
            elif command in ("q", "quit", "n", "no"):
                self.quit()
            else:
                self.show_prompt("Type 'r' for a rematch or 'q' to quit: ")
        elif not command:
            return
        elif self.state == ClientState.PAUSED:
            say("  Game paused - waiting for your teammate to reconnect...")
        elif self.state in (ClientState.WAITING, ClientState.GAME_START):
            teammate = (self.board or {}).get("current_turn")
            if teammate is None:
                say("  The round is starting...")
            else:
                say(f"  Not your turn yet - waiting for Player {teammate} "
                    f"({self.names.get(teammate, '?')}).")
        elif self.state == ClientState.REMATCH_WAIT:
            say("  Still waiting for your teammate's rematch vote...")
        else:
            say("  Waiting for another player to join the lobby...")

    def submit_guess(self, guess: str) -> None:
        """Validate locally, then send GUESS (MY_TURN -> WAITING)."""
        board = self.board or {}
        tried = set(board.get("guessed", [])) | set(board.get("wrong", []))
        if not guess:
            problem = "Type a letter or the whole word."
        elif not proto.is_letters(guess):
            problem = "Guesses may only use the letters a-z."
        elif len(guess) not in (1, self.word_length):
            problem = (f"Guess one letter, or the whole word "
                       f"({self.word_length} letters).")
        elif guess in tried:
            problem = f"'{guess}' was already tried."
        else:
            problem = None
        if problem:
            say(f"  {problem}")
            return self.show_prompt("Your guess> ")
        self.seq += 1
        kind = "letter" if len(guess) == 1 else "word"
        if self.send(proto.GUESS, seq=self.seq, kind=kind, value=guess):
            self.pending_seq = self.seq
            self.set_state(ClientState.WAITING)

    # ------------------------------------------------------ rendering
    def who(self, player_id) -> str:
        if player_id == self.player_id:
            return "You"
        return f"Player {player_id} ({self.names.get(player_id, '?')})"

    def describe_move(self, move: dict) -> str:
        actor = self.who(move["player_id"])
        if move["kind"] == "timeout":
            return (f"\n>> {actor} ran out of time - turn skipped "
                    f"(no strike).")
        what = f"the word '{move['value']}'" if move["kind"] == "word" \
            else f"'{move['value']}'"
        if move["correct"]:
            return f"\n>> {actor} guessed {what} - correct!"
        return f"\n>> {actor} guessed {what} - wrong, +1 strike."

    def draw_board(self) -> None:
        board = self.board
        strikes = board["strikes"]
        art = GALLOWS[min(strikes, len(GALLOWS) - 1)]
        meter = "X" * strikes + "." * max(0, self.max_strikes - strikes)
        info = [
            f"Round {self.round}",
            "Word:     " + " ".join(board["masked"].upper()),
            f"Strikes:  {strikes}/{self.max_strikes}  [{meter}]",
            "Wrong:    " + (", ".join(board["wrong"]) or "-"),
            "Found:    " + (", ".join(board["guessed"]) or "-"),
            f"Turns used: {board['turn_count']}",
            "",
        ]
        say(THIN_RULE)
        for left, right in zip(art, info):
            say(f"  {left}   {right}".rstrip())
        say(THIN_RULE)

    def prompt_turn(self) -> None:
        say(f"  >>> Your Turn, {self.username}! Guess a letter or the "
            f"whole word ({self.turn_timeout}s). <<<")
        self.show_prompt("Your guess> ")

    def show_prompt(self, text: str) -> None:
        print(text, end="", flush=True)

    def reprompt(self) -> None:
        if self.state == ClientState.MY_TURN:
            self.show_prompt("Your guess> ")
        elif self.state == ClientState.GAME_OVER:
            self.show_prompt("rematch> ")

    @staticmethod
    def score_line(board: dict) -> str:
        best = board.get("best_turns")
        return (f"Team score - rounds: {board['rounds_played']}  "
                f"wins: {board['wins']}  losses: {board['losses']}  "
                f"best: {f'{best} turns' if best is not None else '-'}")

    def show_help(self) -> None:
        say("  On your turn type one letter (e.g. e) or the whole word.")
        say("  Commands: /board shows the board, /help shows this, "
            "/quit leaves.")
        say("  Fewer turns is a better team score. 6 wrong guesses and "
            "you both lose.")
        self.reprompt()


# ---------------------------------------------------------------------------
def main(argv=None) -> int:
    args = parse_args(argv)
    server_ip = resolve_server(args.hostname)      # DNS, exits on failure
    say(f"[*] Resolved {args.hostname} -> {server_ip}")
    username = args.username or ask_username()
    store = SessionStore(username, server_ip, args.port)
    token = None if args.no_resume else store.load()
    sock = connect_to_server(args.hostname, server_ip, args.port)
    client = HangmanClient(sock, username, verbose=args.verbose,
                           store=store, resume_token=token)
    try:
        return client.run()
    except KeyboardInterrupt:
        # Ctrl+C is the "abrupt disconnect" from the Sprint 5 demo: no
        # DISCONNECT frame, the seat stays held. Use /quit to really leave.
        client.abort()
        return 130


if __name__ == "__main__":
    sys.exit(main())
