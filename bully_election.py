import json
import socket
import sys
import threading
import time

NODE_IDS = [1, 2, 3, 4, 5]
HEARTBEAT_INTERVAL = 0.25
ELECTION_TIMEOUT = 0.45
COORDINATOR_WAIT_TIMEOUT = 1.0
HEARTBEAT_TIMEOUTS = {
    1: 1.80,
    2: 0.75,
    3: 1.50,
    4: 2.00,
    5: 1.00,
}

log_lock = threading.Lock()


def log(message):
    with log_lock:
        print(message, flush=True)


class BullyNode(threading.Thread):
    """Simulates a process participating in the Bully leader election protocol."""

    def __init__(self, pid, peers, sock, hb_timeout):
        super().__init__(name=f"P{pid}", daemon=True)
        self.pid = pid
        self.peers = peers
        self.sock = sock
        self.sock.settimeout(0.05)
        self.hb_timeout = hb_timeout

        self.stop_event = threading.Event()
        self._state_lock = threading.Lock()
        self.leader_id = 5
        self.in_election = False
        self.got_ok = False
        self.election_deadline = 0.0
        self.coord_deadline = 0.0
        self.last_heartbeat = time.monotonic()
        self.last_hb_sent = 0.0

    def get_status(self):
        with self._state_lock:
            return self.leader_id, self.in_election

    def _send(self, target_pid, msg_type):
        payload = json.dumps({"type": msg_type, "sender": self.pid}).encode("utf-8")
        try:
            self.sock.sendto(payload, self.peers[target_pid])
        except OSError:
            pass

    def start_election(self):
        with self._state_lock:
            if self.in_election:
                return
            self.in_election = True
            self.got_ok = False
            self.election_deadline = time.monotonic() + ELECTION_TIMEOUT

        higher = [p for p in sorted(self.peers) if p > self.pid]
        if higher:
            targets = ", ".join(f"P{p}" for p in higher)
            log(f"[P{self.pid}] Send ELECTION -> {targets}")
            for peer_id in higher:
                self._send(peer_id, "ELECTION")
        else:
            self.announce_coordinator()

    def announce_coordinator(self):
        with self._state_lock:
            self.leader_id = self.pid
            self.in_election = False
            self.got_ok = False
            self.last_hb_sent = 0.0

        lower = [p for p in sorted(self.peers) if p < self.pid]
        targets = ", ".join(f"P{p}" for p in lower)
        log(f"[P{self.pid}] Broadcast COORDINATOR victory to {targets}")
        for peer_id in lower:
            self._send(peer_id, "COORDINATOR")

    def handle_message(self, msg):
        msg_type = msg.get("type")
        sender = msg.get("sender")
        if sender is None:
            return

        if msg_type == "HEARTBEAT":
            with self._state_lock:
                if sender == self.leader_id or sender > (self.leader_id or 0):
                    self.leader_id = sender
                    self.last_heartbeat = time.monotonic()

        elif msg_type == "ELECTION":
            if self.pid > sender:
                log(f"[P{self.pid}] Recv ELECTION from P{sender} -> Reply OK")
                self._send(sender, "OK")
                self.start_election()

        elif msg_type == "OK":
            if sender > self.pid:
                should_log = False
                with self._state_lock:
                    if self.in_election and not self.got_ok:
                        self.got_ok = True
                        self.coord_deadline = (
                            time.monotonic() + COORDINATOR_WAIT_TIMEOUT
                        )
                        should_log = True
                if should_log:
                    log(f"[P{self.pid}] Recv OK from P{sender} -> Stepping back")

        elif msg_type == "COORDINATOR":
            with self._state_lock:
                self.leader_id = sender
                self.in_election = False
                self.got_ok = False
                self.last_heartbeat = time.monotonic()
            log(f"[P{self.pid}] Recv COORDINATOR -> New leader is P{sender}")

    def run(self):
        while not self.stop_event.is_set():
            data = None
            try:
                data, _ = self.sock.recvfrom(1024)
            except (socket.timeout, ConnectionResetError):
                # Ignore socket poll timeouts and Windows WSAECONNRESET (10054)
                # triggered by ICMP Port Unreachable from dead localhost peers.
                data = None
            except OSError:
                if self.stop_event.is_set():
                    break

            if self.stop_event.is_set():
                break

            if data:
                try:
                    msg = json.loads(data.decode("utf-8"))
                except (UnicodeDecodeError, json.JSONDecodeError):
                    msg = None
                if msg:
                    self.handle_message(msg)

            now = time.monotonic()
            action = None
            with self._state_lock:
                if self.leader_id == self.pid:
                    if now - self.last_hb_sent >= HEARTBEAT_INTERVAL:
                        self.last_hb_sent = now
                        action = "SEND_HEARTBEAT"
                elif not self.in_election:
                    if now - self.last_heartbeat >= self.hb_timeout:
                        action = "TIMEOUT_ELECTION"
                else:
                    if not self.got_ok and now >= self.election_deadline:
                        action = "ELECTION_WON"
                    elif self.got_ok and now >= self.coord_deadline:
                        self.in_election = False
                        action = "RESTART_ELECTION"

            if action == "SEND_HEARTBEAT":
                for peer_id in sorted(self.peers):
                    if peer_id != self.pid:
                        self._send(peer_id, "HEARTBEAT")
            elif action == "TIMEOUT_ELECTION":
                log(f"[P{self.pid}] Timeout detected! Initiating Election...")
                self.start_election()
            elif action == "ELECTION_WON":
                higher = ", ".join(
                    f"P{p}" for p in sorted(self.peers) if p > self.pid
                )
                log(f"[P{self.pid}] Timeout waiting for {higher} -> NEW LEADER!")
                self.announce_coordinator()
            elif action == "RESTART_ELECTION":
                self.start_election()

    def terminate(self):
        self.stop_event.set()
        try:
            self.sock.close()
        except OSError:
            pass


def run_simulation():
    sockets = {}
    peers = {}
    for pid in NODE_IDS:
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.bind(("127.0.0.1", 0))
        sockets[pid] = sock
        peers[pid] = sock.getsockname()

    nodes = {
        pid: BullyNode(pid, peers, sockets[pid], HEARTBEAT_TIMEOUTS[pid])
        for pid in NODE_IDS
    }

    for pid in NODE_IDS:
        nodes[pid].start()

    log("[SYSTEM] Cluster started (P1..P5). Active Leader: P5.")
    time.sleep(0.8)

    nodes[5].terminate()
    nodes[5].join(timeout=1.0)
    log("[SYSTEM] Active Leader P5 terminated.")

    deadline = time.monotonic() + 5.0
    converged = False
    while time.monotonic() < deadline:
        statuses = [nodes[p].get_status() for p in (1, 2, 3, 4)]
        if all(leader == 4 and not electing for leader, electing in statuses):
            converged = True
            break
        time.sleep(0.05)

    if converged:
        time.sleep(0.5)

    passed = all(nodes[p].get_status()[0] == 4 for p in (1, 2, 3, 4))
    if passed:
        log(
            "[SYSTEM] Verification PASSED: "
            "All surviving nodes (P1..P4) elected P4 as leader."
        )
    else:
        log("[SYSTEM] Verification FAILED: Cluster did not converge on P4.")

    for pid in (1, 2, 3, 4):
        nodes[pid].terminate()
        nodes[pid].join(timeout=1.0)

    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(run_simulation())
