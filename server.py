#!/usr/bin/env python3
"""Co-op Hangman game server (CS 457 Sprint 3).

Usage:
    python3 server.py -h
    python3 server.py -p 5050

Architecture (``concurrency_design.md``, Sprint 2): one thread runs a
non-blocking event loop on ``selectors.DefaultSelector``. Each pass asks
the OS which sockets are ready, services only those, then fires any timers
that are due. No call ever blocks on a single client, so a slow or silent
player cannot stall the other player, a new connection, or the turn timer.
Because a single thread owns all game state, handlers run one at a time
and no locks are needed.

Game logic follows the server FSM in ``fsm_specification.md`` (Sprint 1):

    INIT -> LOBBY -> GAME_START -> PLAYER_TURN -> EVALUATE_MOVE
         -> CHECK_GAME_END -> (PLAYER_TURN | GAME_OVER) -> CLEANUP
         -> (GAME_START on rematch | LOBBY)
"""

from __future__ import annotations

import argparse
import logging
import random
import selectors
import signal
import socket
import sys
import time
from dataclasses import asdict, dataclass, field
from typing import Callable

import protocol as proto

# ---------------------------------------------------------------------------
# Server tuning (Sprint 2, sections 2.2-2.5)
# ---------------------------------------------------------------------------
LISTEN_HOST = "0.0.0.0"      # all interfaces, required by the assignment
BACKLOG = 8
MAX_CONNECTIONS = 8          # 2 seats + 6 pending; guards against floods
MAX_OUTBUF = 64 * 1024       # drop a client that stops reading
RECV_SIZE = 4096
JOIN_TIMEOUT = 10.0          # seconds a new connection has to send JOIN
IDLE_TIMEOUT = 45.0          # seconds without any bytes from a client
LIVENESS_INTERVAL = 5.0      # how often idle clients are swept
FLUSH_TIMEOUT = 5.0          # max wait to flush a final message
MAX_SELECT_WAIT = 1.0        # keeps Ctrl-C responsive on every platform
SEATS = (1, 2)

# Built-in word list, loaded into memory at INIT (no file I/O in the loop).
DEFAULT_WORDS = (
    "network", "socket", "packet", "router", "switch", "protocol",
    "latency", "bandwidth", "gateway", "firewall", "subnet", "server",
    "client", "handshake", "datagram", "ethernet", "frame", "buffer",
    "address", "domain", "wireless", "cable", "signal", "channel",
    "session", "transport", "payload", "header", "checksum", "hangman",
)


class State:
    """Server FSM states (Sprint 1, section 1)."""

    INIT = "INIT"
    LOBBY = "LOBBY"
    GAME_START = "GAME_START"
    PLAYER_TURN = "PLAYER_TURN"
    EVALUATE_MOVE = "EVALUATE_MOVE"
    CHECK_GAME_END = "CHECK_GAME_END"
    GAME_OVER = "GAME_OVER"
    CLEANUP = "CLEANUP"
    STOPPED = "STOPPED"

    IN_ROUND = frozenset({GAME_START, PLAYER_TURN, EVALUATE_MOVE,
                          CHECK_GAME_END})


log = logging.getLogger("server")


# ---------------------------------------------------------------------------
# Data structures (Sprint 2, sections 1.1 and 4)
# ---------------------------------------------------------------------------
@dataclass(eq=False)
class Client:
    """One TCP connection and its private buffers."""

    sock: socket.socket
    addr: tuple
    fd: int                       # saved at accept; fileno() is -1 later
    framer: proto.LineFramer = field(default_factory=proto.LineFramer)
    outbuf: bytearray = field(default_factory=bytearray)
    username: str | None = None
    player_id: int | None = None  # 1 or 2 once seated
    close_after_flush: bool = False
    closed: bool = False
    last_recv: float = 0.0        # monotonic time of last received byte

    @property
    def label(self) -> str:
        """Short name for log lines, e.g. ``alice(P1)`` or ``127.0.0.1:5``."""
        if self.username:
            seat = f"P{self.player_id}" if self.player_id else "-"
            return f"{self.username}({seat})"
        return f"{self.addr[0]}:{self.addr[1]}"


@dataclass
class Game:
    """State of one round. Only the event-loop thread ever touches it."""

    round: int
    word: str
    first_turn: int
    current_turn: int
    guessed: list = field(default_factory=list)  # correct letters
    wrong: list = field(default_factory=list)    # wrong letters and words
    strikes: int = 0
    turn_count: int = 0
    turn_id: int = 0          # bumps every turn; stale-timer guard
    last_move: dict | None = None
    solved_by: int | None = None

    @property
    def masked(self) -> str:
        """The word with unrevealed letters shown as '_'."""
        return "".join(ch if ch in self.guessed else "_" for ch in self.word)

    @property
    def solved(self) -> bool:
        return "_" not in self.masked


@dataclass
class RoundRecord:
    round: int
    result: str               # "WIN", "LOSE" or "ABORTED"
    turn_count: int
    strikes: int
    solved_by: int | None


@dataclass
class Scoreboard:
    """Round history for the current pair of players."""

    history: list = field(default_factory=list)

    def to_json(self) -> dict:
        finished = [r for r in self.history if r.result != "ABORTED"]
        wins = [r for r in finished if r.result == "WIN"]
        return {
            "rounds_played": len(finished),
            "wins": len(wins),
            "losses": len(finished) - len(wins),
            "best_turns": min((r.turn_count for r in wins), default=None),
            "history": [asdict(r) for r in self.history],
        }


@dataclass
class Timer:
    deadline: float           # time.monotonic() value
    callback: Callable[[], None]


# ---------------------------------------------------------------------------
# The server
# ---------------------------------------------------------------------------
class HangmanServer:
    """Single-threaded selectors server that runs the game FSM."""

    def __init__(self, port: int, words=DEFAULT_WORDS,
                 turn_timeout: int = proto.TURN_TIMEOUT,
                 rematch_timeout: int = proto.REMATCH_TIMEOUT):
        self.port = port
        self.words = tuple(words)
        self.turn_timeout = turn_timeout
        self.rematch_timeout = rematch_timeout

        self.sel = selectors.DefaultSelector()
        self.lsock: socket.socket | None = None
        self.wake_r: socket.socket | None = None   # Ctrl-C wakeup pair
        self.wake_w: socket.socket | None = None

        self.clients: dict = {}      # fd -> Client, every open connection
        self.seats: dict = {}        # player_id -> Client
        self.state = State.INIT
        self.game: Game | None = None
        self.scoreboard = Scoreboard()
        self.used_words: set = set()
        self.rematch_votes: set = set()
        self.timers: dict = {}       # name -> Timer
        self.running = False

    # ----------------------------------------------------------- FSM core
    def transition(self, new_state: str, why: str = "") -> None:
        """Move the server FSM to ``new_state`` and log the edge."""
        suffix = f"  ({why})" if why else ""
        log.info("[FSM] %s -> %s%s", self.state, new_state, suffix)
        self.state = new_state

    # ------------------------------------------------------ INIT / startup
    def start(self) -> None:
        """INIT state: create, bind and register the listening socket."""
        self.lsock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        # Allow an immediate restart without "Address already in use".
        self.lsock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.lsock.bind((LISTEN_HOST, self.port))
        self.lsock.listen(BACKLOG)
        self.lsock.setblocking(False)
        self.sel.register(self.lsock, selectors.EVENT_READ, data=None)

        # A socket pair lets the signal handler wake select() at once.
        self.wake_r, self.wake_w = socket.socketpair()
        self.wake_r.setblocking(False)
        self.wake_w.setblocking(False)
        self.sel.register(self.wake_r, selectors.EVENT_READ, data="WAKEUP")

        log.info("[NET] Listening on %s:%d (TCP, %d words loaded)",
                 LISTEN_HOST, self.port, len(self.words))
        self.arm_timer("liveness", LIVENESS_INTERVAL, self.sweep_idle)
        self.transition(State.LOBBY, "bound and listening")

    def request_stop(self, *_args) -> None:
        """Signal handler for Ctrl-C / SIGTERM: stop the loop safely."""
        self.running = False
        try:
            self.wake_w.send(b"x")
        except OSError:
            pass

    # ---------------------------------------------------------- event loop
    def serve_forever(self) -> None:
        """Main loop: service ready sockets, then fire expired timers."""
        self.running = True
        while self.running:
            events = self.sel.select(self.next_timer_timeout())
            for key, mask in events:
                if key.data is None:
                    self.accept()
                elif key.data == "WAKEUP":
                    self.drain_wakeup()
                else:
                    client = key.data
                    if mask & selectors.EVENT_READ:
                        self.on_readable(client)
                    if mask & selectors.EVENT_WRITE and not client.closed:
                        self.on_writable(client)
            self.fire_expired_timers(time.monotonic())
        self.shutdown()

    def drain_wakeup(self) -> None:
        try:
            while self.wake_r.recv(64):
                pass
        except (BlockingIOError, OSError):
            pass

    # -------------------------------------------------------------- timers
    def arm_timer(self, name: str, delay: float,
                  callback: Callable[[], None]) -> None:
        """Start (or restart) the timer ``name`` to fire after ``delay``."""
        self.timers[name] = Timer(time.monotonic() + delay, callback)

    def cancel_timer(self, name: str) -> None:
        self.timers.pop(name, None)

    def next_timer_timeout(self) -> float:
        """Seconds select() may sleep before the earliest timer is due."""
        if not self.timers:
            return MAX_SELECT_WAIT
        soonest = min(t.deadline for t in self.timers.values())
        return max(0.0, min(MAX_SELECT_WAIT, soonest - time.monotonic()))

    def fire_expired_timers(self, now: float) -> None:
        for name, timer in list(self.timers.items()):
            # A callback may cancel or re-arm other timers; skip those.
            if self.timers.get(name) is timer and timer.deadline <= now:
                del self.timers[name]
                timer.callback()

    # -------------------------------------------- connection lifecycle
    def accept(self) -> None:
        """Listener is readable: accept one connection without blocking."""
        try:
            sock, addr = self.lsock.accept()
        except (BlockingIOError, InterruptedError):
            return
        if len(self.clients) >= MAX_CONNECTIONS:
            log.warning("[NET] Refusing %s:%d, connection limit reached",
                        *addr)
            sock.close()
            return
        sock.setblocking(False)
        client = Client(sock, addr, fd=sock.fileno(),
                        last_recv=time.monotonic())
        self.clients[client.fd] = client
        self.sel.register(sock, selectors.EVENT_READ, data=client)
        self.arm_timer(f"join:{client.fd}", JOIN_TIMEOUT,
                       lambda c=client: self.on_join_timeout(c))
        log.info("[NET] Connection from %s:%d (%d open)",
                 addr[0], addr[1], len(self.clients))

    def on_readable(self, client: Client) -> None:
        """Read whatever bytes arrived and dispatch every complete frame."""
        try:
            data = client.sock.recv(RECV_SIZE)
        except (BlockingIOError, InterruptedError):
            return
        except OSError:
            return self.close(client, "RESET")
        if not data:
            return self.close(client, "EOF")
        client.last_recv = time.monotonic()
        if client.close_after_flush:
            return                     # already leaving: ignore input
        client.framer.feed(data)
        while True:
            try:
                line = client.framer.next_frame()
            except proto.FrameTooLarge as exc:
                return self.send_error(client, exc.code, exc.message)
            if line is None:
                break
            self.dispatch(client, line)
            if client.closed or client.close_after_flush:
                return                 # stop reading after a fatal error

    def send(self, client: Client, msg_type: str, **fields) -> None:
        """Queue one framed message; on_writable() sends it when ready."""
        if client.closed or client.close_after_flush:
            return                     # never write to a closing client
        client.outbuf += proto.encode(msg_type, **fields)
        if msg_type in (proto.PING, proto.PONG):
            log.debug("[TX] %s <- %s", client.label, msg_type)
        else:
            log.info("[TX] %s <- %s", client.label, msg_type)
        if len(client.outbuf) > MAX_OUTBUF:
            # The peer stopped reading. Close it from the timer loop, not
            # here, so a broadcast in progress is never torn down midway.
            client.outbuf.clear()
            client.close_after_flush = True
            self.arm_timer(f"flush:{client.fd}", 0,
                           lambda c=client: self.close(c, "SLOW_CONSUMER"))
            return
        self.sel.modify(client.sock,
                        selectors.EVENT_READ | selectors.EVENT_WRITE,
                        data=client)

    def broadcast(self, msg_type: str, **fields) -> None:
        """Send the same message to every seated player."""
        for player_id in SEATS:
            if player_id in self.seats:
                self.send(self.seats[player_id], msg_type, **fields)

    def on_writable(self, client: Client) -> None:
        """Socket can accept more bytes: send as much of outbuf as fits."""
        try:
            sent = client.sock.send(client.outbuf)
        except (BlockingIOError, InterruptedError):
            return
        except OSError:
            return self.close(client, "RESET")
        del client.outbuf[:sent]
        if not client.outbuf:
            self.sel.modify(client.sock, selectors.EVENT_READ, data=client)
            if client.close_after_flush:
                self.close(client, "FLUSHED")

    def drop(self, client: Client, reason: str) -> None:
        """Close ``client`` once its queued bytes are sent.

        The seat is released right away so the game reacts immediately
        instead of waiting for the flush.
        """
        client.close_after_flush = True
        self.arm_timer(f"flush:{client.fd}", FLUSH_TIMEOUT,
                       lambda c=client: self.close(c, "FLUSH_TIMEOUT"))
        if not client.outbuf:
            self.close(client, reason)
        elif client.player_id is not None:
            self.release_seat(client, reason)

    def close(self, client: Client, reason: str) -> None:
        """Single teardown path for every connection (idempotent)."""
        if client.closed:
            return
        client.closed = True
        try:
            self.sel.unregister(client.sock)
        except (KeyError, ValueError):
            pass
        client.sock.close()
        self.clients.pop(client.fd, None)
        self.cancel_timer(f"join:{client.fd}")
        self.cancel_timer(f"flush:{client.fd}")
        log.info("[NET] Closed %s (%s), %d open",
                 client.label, reason, len(self.clients))
        if client.player_id is not None:
            self.release_seat(client, reason)

    def release_seat(self, client: Client, reason: str) -> None:
        """Free a player's seat and let the game react to the departure."""
        self.unseat(client)
        self.on_player_left(client, reason)

    def unseat(self, client: Client) -> None:
        if client.player_id is not None:
            self.seats.pop(client.player_id, None)
            client.player_id = None

    def send_error(self, client: Client, code: str, message: str,
                   ref_seq: int | None = None) -> None:
        """Send ERROR; fatal codes also close the connection after flush."""
        fatal = proto.ERROR_FATAL[code]
        log.info("[ERR] %s: %s - %s%s", client.label, code, message,
                 " (fatal)" if fatal else "")
        self.send(client, proto.ERROR, code=code, message=message,
                  ref_seq=ref_seq, fatal=fatal)
        if fatal:
            self.drop(client, code)

    def disconnect_idle(self, client: Client, why: str) -> None:
        log.info("[NET] %s is idle (%s)", client.label, why)
        self.send(client, proto.DISCONNECT, reason="IDLE")
        self.drop(client, "IDLE")

    # ------------------------------------------------- timer callbacks
    def on_join_timeout(self, client: Client) -> None:
        if not client.closed and client.player_id is None:
            self.disconnect_idle(client, f"no JOIN within {JOIN_TIMEOUT:g}s")

    def sweep_idle(self) -> None:
        """Drop any client that has sent nothing for IDLE_TIMEOUT."""
        now = time.monotonic()
        for client in list(self.clients.values()):
            if (not client.close_after_flush
                    and now - client.last_recv > IDLE_TIMEOUT):
                self.disconnect_idle(client,
                                     f"silent for {IDLE_TIMEOUT:g}s")
        self.arm_timer("liveness", LIVENESS_INTERVAL, self.sweep_idle)

    # -------------------------------------------------------- dispatch
    def dispatch(self, client: Client, line: bytes) -> None:
        """Decode one frame and route it to its handler."""
        try:
            msg = proto.decode(line)
        except proto.ProtocolError as exc:
            return self.send_error(client, exc.code, exc.message)

        msg_type = msg["type"]
        if msg_type in (proto.PING, proto.PONG):
            log.debug("[RX] %s -> %s", client.label, msg_type)
        else:
            log.info("[RX] %s -> %s", client.label, line.decode("utf-8"))

        if msg_type not in proto.CLIENT_TO_SERVER:
            return self.send_error(
                client, "WRONG_STATE",
                f"{msg_type} is only sent by the server")
        handler = {
            proto.JOIN: self.handle_join,
            proto.GUESS: self.handle_guess,
            proto.REMATCH: self.handle_rematch,
            proto.PING: self.handle_ping,
            proto.PONG: lambda c, m: None,  # liveness already updated
            proto.DISCONNECT: self.handle_disconnect,
        }[msg_type]
        if client.player_id is None and msg_type in (proto.GUESS,
                                                     proto.REMATCH):
            return self.send_error(client, "WRONG_STATE",
                                   "send JOIN before playing")
        handler(client, msg)

    # -------------------------------------------------------- handlers
    def handle_ping(self, client: Client, _msg: dict) -> None:
        self.send(client, proto.PONG)

    def handle_disconnect(self, client: Client, _msg: dict) -> None:
        log.info("[NET] %s sent DISCONNECT (QUIT)", client.label)
        self.close(client, "QUIT")

    def handle_join(self, client: Client, msg: dict) -> None:
        """LOBBY: seat a new player; the second seat starts the game."""
        username = msg.get("username")
        if client.player_id is not None:
            return self.send_error(client, "WRONG_STATE",
                                   "you have already joined")
        if len(self.seats) >= len(SEATS) or self.state != State.LOBBY:
            return self.send_error(client, "LOBBY_FULL",
                                   "a game is already in progress "
                                   "with 2 players")
        if not proto.valid_username(username):
            return self.send_error(client, "INVALID_USERNAME",
                                   "username must be 1-16 letters, "
                                   "digits, '_' or '-'")
        taken = {c.username.lower() for c in self.seats.values()}
        if username.lower() in taken:
            return self.send_error(client, "USERNAME_TAKEN",
                                   f"'{username}' is already in the lobby")

        player_id = min(s for s in SEATS if s not in self.seats)
        client.username = username
        client.player_id = player_id
        self.seats[player_id] = client
        self.cancel_timer(f"join:{client.fd}")
        log.info("[LOBBY] %s took seat %d (%d/2)",
                 username, player_id, len(self.seats))
        self.send(client, proto.WELCOME, player_id=player_id,
                  username=username)
        self.broadcast_lobby_wait()
        self.transition(State.LOBBY,
                        f"JOIN accepted ({len(self.seats)} of 2)")
        if len(self.seats) == len(SEATS):
            self.start_round("second JOIN accepted (2 of 2)")

    def handle_guess(self, client: Client, msg: dict) -> None:
        """PLAYER_TURN -> EVALUATE_MOVE -> CHECK_GAME_END."""
        seq = msg.get("seq")
        ref_seq = seq if proto.is_int(seq) else None
        if self.state != State.PLAYER_TURN:
            return self.send_error(client, "WRONG_STATE",
                                   "no turn is in progress", ref_seq)
        if ref_seq is None:
            return self.send_error(client, "BAD_MESSAGE",
                                   "GUESS needs an integer 'seq'")
        game = self.game
        if client.player_id != game.current_turn:
            # Out-of-turn moves never change game state.
            self.send_error(client, "NOT_YOUR_TURN",
                            f"it is Player {game.current_turn}'s turn",
                            ref_seq)
            return self.transition(State.PLAYER_TURN,
                                   "out-of-turn GUESS discarded")

        self.transition(State.EVALUATE_MOVE,
                        f"GUESS from {client.label}")
        kind, value = msg.get("kind"), msg.get("value")
        problem = self.validate_guess(kind, value)
        if problem:
            self.transition(State.PLAYER_TURN, "invalid guess, retry")
            return self.send_error(client, "INVALID_GUESS", problem, ref_seq)
        if value in game.guessed or value in game.wrong:
            self.transition(State.PLAYER_TURN, "repeated guess, retry")
            return self.send_error(client, "ALREADY_GUESSED",
                                   f"'{value}' was already tried", ref_seq)

        # Valid move: it ends this turn, so stop the turn timer.
        self.cancel_timer("turn")
        game.turn_count += 1
        if kind == "letter":
            correct = value in game.word
            (game.guessed if correct else game.wrong).append(value)
        else:
            correct = value == game.word
            if correct:
                game.guessed.extend(ch for ch in sorted(set(game.word))
                                    if ch not in game.guessed)
            else:
                game.wrong.append(value)
        if not correct:
            game.strikes += 1
        game.last_move = {"player_id": client.player_id, "kind": kind,
                          "value": value, "correct": correct}
        if correct and game.solved:
            game.solved_by = client.player_id
        log.info("[GAME] %s guessed %s '%s': %s  masked=%s strikes=%d/%d",
                 client.label, kind, value,
                 "HIT" if correct else "MISS", game.masked,
                 game.strikes, proto.MAX_STRIKES)
        self.transition(State.CHECK_GAME_END, "valid move applied")
        self.check_game_end()

    def validate_guess(self, kind, value) -> str | None:
        """Return why a guess is malformed, or None if it is well formed."""
        if kind not in ("letter", "word"):
            return "kind must be 'letter' or 'word'"
        if not isinstance(value, str) or not proto.is_letters(value):
            return "a guess may only contain lowercase letters a-z"
        if kind == "letter" and len(value) != 1:
            return "a letter guess must be exactly 1 letter"
        if kind == "word" and len(value) != len(self.game.word):
            return f"a word guess must be {len(self.game.word)} letters"
        return None

    def handle_rematch(self, client: Client, _msg: dict) -> None:
        """CLEANUP: count votes; both votes start the next round."""
        if self.state != State.CLEANUP:
            return self.send_error(client, "WRONG_STATE",
                                   "rematch voting is not open")
        self.rematch_votes.add(client.player_id)
        log.info("[GAME] %s voted REMATCH (%d/2)",
                 client.label, len(self.rematch_votes))
        if self.rematch_votes >= set(SEATS):
            self.cancel_timer("rematch")
            self.start_round("both players voted REMATCH")

    # ------------------------------------------------------- game flow
    def broadcast_lobby_wait(self) -> None:
        players = [self.seats[s].username for s in SEATS if s in self.seats]
        self.broadcast(proto.LOBBY_WAIT, players=players,
                       needed=len(SEATS) - len(players))

    def pick_word(self) -> str:
        fresh = [w for w in self.words if w not in self.used_words]
        word = random.choice(fresh or self.words)
        self.used_words.add(word)
        return word

    def start_round(self, why: str) -> None:
        """GAME_START: choose a word and first player, then broadcast."""
        self.transition(State.GAME_START, why)
        first = random.choice(SEATS)
        self.game = Game(round=len(self.scoreboard.history) + 1,
                         word=self.pick_word(),
                         first_turn=first, current_turn=first)
        self.rematch_votes.clear()
        log.info("[GAME] Round %d: hidden word '%s' (%d letters), "
                 "Player %d goes first", self.game.round, self.game.word,
                 len(self.game.word), first)
        players = [{"id": s, "username": self.seats[s].username}
                   for s in SEATS]
        self.broadcast(proto.GAME_START, round=self.game.round,
                       word_length=len(self.game.word),
                       max_strikes=proto.MAX_STRIKES,
                       turn_timeout=self.turn_timeout,
                       players=players, first_turn=first,
                       scoreboard=self.scoreboard.to_json())
        self.begin_turn("first turn")

    def begin_turn(self, why: str) -> None:
        """Enter PLAYER_TURN, broadcast the board, arm the turn timer."""
        self.transition(State.PLAYER_TURN,
                        f"{why}, Player {self.game.current_turn} to move")
        self.broadcast_state()
        token = self.game.turn_id
        self.arm_timer("turn", self.turn_timeout,
                       lambda: self.on_turn_timeout(token))

    def broadcast_state(self) -> None:
        g = self.game
        self.broadcast(proto.STATE_UPDATE, masked=g.masked,
                       guessed=list(g.guessed), wrong=list(g.wrong),
                       strikes=g.strikes, turn_count=g.turn_count,
                       current_turn=g.current_turn, last_move=g.last_move)

    def on_turn_timeout(self, token: int) -> None:
        """30 s passed without a move: the turn counts but adds no strike."""
        if self.state != State.PLAYER_TURN or token != self.game.turn_id:
            return                    # stale: a guess already ended it
        g = self.game
        log.info("[GAME] Player %d timed out after %ds",
                 g.current_turn, self.turn_timeout)
        g.turn_count += 1
        g.last_move = {"player_id": g.current_turn, "kind": "timeout",
                       "value": None, "correct": False}
        self.transition(State.CHECK_GAME_END, "turn timer expired")
        self.check_game_end()

    def check_game_end(self) -> None:
        """CHECK_GAME_END: finish the round or pass the turn."""
        g = self.game
        if g.solved:
            reason = ("WORD_GUESSED" if g.last_move["kind"] == "word"
                      else "ALL_LETTERS_REVEALED")
            return self.end_round("WIN", reason)
        if g.strikes >= proto.MAX_STRIKES:
            return self.end_round("LOSE", "MAX_STRIKES")
        g.current_turn = 2 if g.current_turn == 1 else 1
        g.turn_id += 1
        self.begin_turn("round continues")

    def end_round(self, result: str, reason: str) -> None:
        """GAME_OVER: record the round, broadcast, open rematch voting."""
        g = self.game
        self.cancel_timer("turn")
        self.transition(State.GAME_OVER, f"{result} ({reason})")
        self.scoreboard.history.append(RoundRecord(
            g.round, result, g.turn_count, g.strikes, g.solved_by))
        aborted = result == "ABORTED"
        self.broadcast(proto.GAME_OVER, result=result, reason=reason,
                       word=g.word, turn_count=g.turn_count,
                       strikes=g.strikes, solved_by=g.solved_by,
                       rematch_timeout=0 if aborted else self.rematch_timeout,
                       scoreboard=self.scoreboard.to_json())
        if aborted:
            return
        self.transition(State.CLEANUP,
                        f"rematch vote open for {self.rematch_timeout}s")
        self.arm_timer("rematch", self.rematch_timeout,
                       self.on_rematch_timeout)

    def on_rematch_timeout(self) -> None:
        """Drop players who did not vote; voters go back to the lobby."""
        if self.state != State.CLEANUP:
            return
        for player_id in SEATS:
            client = self.seats.get(player_id)
            if client and player_id not in self.rematch_votes:
                self.unseat(client)
                self.disconnect_idle(client, "did not vote for a rematch")
        self.return_to_lobby("rematch vote timed out")

    def on_player_left(self, client: Client, reason: str) -> None:
        """React to a seated player leaving, based on the FSM state."""
        log.info("[LOBBY] %s left the game (%s)", client.username, reason)
        if self.state in State.IN_ROUND:
            self.end_round("ABORTED", "PLAYER_QUIT" if reason == "QUIT"
                           else "PLAYER_DISCONNECTED")
            self.return_to_lobby("round aborted")
        elif self.state == State.CLEANUP:
            self.cancel_timer("rematch")
            self.return_to_lobby("player left during rematch vote")
        elif self.state == State.LOBBY:
            self.broadcast_lobby_wait()

    def return_to_lobby(self, why: str) -> None:
        """Reset the pair's scoreboard and wait for a new partner."""
        self.cancel_timer("turn")
        self.cancel_timer("rematch")
        self.game = None
        self.scoreboard = Scoreboard()
        self.used_words.clear()
        self.rematch_votes.clear()
        self.transition(State.LOBBY, why)
        self.broadcast_lobby_wait()

    # ------------------------------------------------------------ shutdown
    def shutdown(self) -> None:
        """Tell every client the server is stopping, then close it all."""
        log.info("[NET] Shutting down, notifying %d client(s)",
                 len(self.clients))
        for client in list(self.clients.values()):
            self.send(client, proto.DISCONNECT, reason="SERVER_SHUTDOWN")
            try:
                client.sock.setblocking(True)
                client.sock.settimeout(1.0)
                client.sock.sendall(client.outbuf)
            except OSError:
                pass
            client.outbuf.clear()
            client.player_id = None    # no game reaction during shutdown
            self.close(client, "SERVER_SHUTDOWN")
        for sock in (self.lsock, self.wake_r, self.wake_w):
            if sock is not None:
                sock.close()
        self.sel.close()
        self.transition(State.STOPPED, "server shutdown")


# ---------------------------------------------------------------------------
# Command line
# ---------------------------------------------------------------------------
def load_words(path: str | None):
    """Return the word list from ``path`` (one word per line) or defaults."""
    if path is None:
        return DEFAULT_WORDS
    try:
        with open(path, encoding="utf-8") as handle:
            words = [w.strip().lower() for w in handle]
    except OSError as exc:
        sys.exit(f"[ERROR] Cannot read word list '{path}': {exc.strerror}")
    words = [w for w in words if proto.is_letters(w) and len(w) <= 64]
    if not words:
        sys.exit(f"[ERROR] Word list '{path}' has no usable a-z words.")
    return tuple(words)


def parse_args(argv=None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="server.py",
        description="Co-op Hangman game server (CS 457). Listens on "
                    "0.0.0.0 so clients on any interface can connect.",
        epilog="examples:\n"
               "  python3 server.py -p 5050\n"
               "  python3 server.py -p 5050 -v       # also log PING/PONG",
        formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument(
        "-p", "--port", required=True, type=proto.port_type,
        metavar="PORT",
        help=f"TCP port to listen on ({proto.MIN_PORT}-{proto.MAX_PORT}, "
             f"project default {proto.DEFAULT_PORT})")
    parser.add_argument(
        "-w", "--words", metavar="FILE",
        help="optional word list, one word per line (default: built-in)")
    parser.add_argument(
        "--turn-timeout", type=int, default=proto.TURN_TIMEOUT,
        metavar="SEC", help="seconds per turn (default: %(default)s)")
    parser.add_argument(
        "--rematch-timeout", type=int, default=proto.REMATCH_TIMEOUT,
        metavar="SEC",
        help="seconds to vote for a rematch (default: %(default)s)")
    parser.add_argument(
        "-v", "--verbose", action="store_true",
        help="debug logging, including PING/PONG heartbeats")
    args = parser.parse_args(argv)
    for name in ("turn_timeout", "rematch_timeout"):
        if getattr(args, name) < 1:
            parser.error(f"--{name.replace('_', '-')} must be at least 1")
    return args


def main(argv=None) -> int:
    args = parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(message)s", datefmt="%H:%M:%S",
        stream=sys.stdout)
    server = HangmanServer(args.port, load_words(args.words),
                           args.turn_timeout, args.rematch_timeout)
    try:
        server.start()
    except OSError as exc:
        log.error("[ERROR] Cannot listen on %s:%d: %s",
                  LISTEN_HOST, args.port, exc.strerror or exc)
        return 1
    signal.signal(signal.SIGINT, server.request_stop)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, server.request_stop)
    log.info("[NET] Press Ctrl-C to stop the server")
    server.serve_forever()
    return 0


if __name__ == "__main__":
    sys.exit(main())
