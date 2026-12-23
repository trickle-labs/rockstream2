"""Single-host application side of the private supervisor pipe.

Only the supervisor has the owner callable. Each application receives a bound
channel. There is no untrusted SQL, command string or caller-selected principal.
"""
import json
import time


def cold_inspection(run, base, proof):
    start = time.monotonic_ns()
    with run.worker('inspect-stale') as child:
        observed = json.loads(base.line(child.stdout))
        remaining = 20_000_000_000 - (time.monotonic_ns() - start)
        proof.require(remaining > 0, 'cold inspection deadline')
        base.equal(child.wait(timeout=remaining / 1_000_000_000), 0)
        base.equal(child.stdout.read(1), '')
    elapsed = time.monotonic_ns() - start
    proof.require(0 <= elapsed <= 20_000_000_000, 'cold inspection deadline')
    proof.record('ms140_inspection_time', elapsed_ns=elapsed)
    run.drain()
    return observed


class Channel:
    def __init__(self, slot, credential):
        if type(slot) is not int or not 0 <= slot < 3 or not credential or not credential.isalnum():
            raise ValueError("invalid application")
        self.slot = slot
        self._credential = credential
        self._pending = None
        self._reply = None

    def submit(self, generation, request, operation, token=None):
        if self._pending is not None or self._reply is not None:
            raise RuntimeError("one request or reply per channel")
        if (operation not in ("register", "pull", "ack", "status", "renew", "cancel")
                or any(type(n) is not int or not 0 <= n < 2**64 for n in (generation, request))
                or (operation in ("pull", "ack")) != (token is not None)
                or (token is not None and (type(token) is not str or not 1 <= len(token) <= 1024
                                            or not token.isascii() or not token.isalnum()))):
            raise ValueError("invalid application request")
        body = f"app {self.slot} {self._credential} {generation} {request} {operation}"
        if token is not None:
            body += " " + token
        if len(body.encode()) + 1 > 2048:
            raise ValueError("oversized request")
        self._pending = body

    def receive(self):
        if self._reply is None:
            raise RuntimeError("no completed request")
        response, deadline = self._reply
        self._reply = None
        if time.monotonic() >= deadline:
            raise TimeoutError("unclaimed reply discarded")
        return response


class Supervisor:
    def __init__(self, credentials):
        if len(credentials) != 3:
            raise ValueError("expected three principals")
        self.channels = tuple(Channel(i, secret) for i, secret in enumerate(credentials))
        self._next = 0

    def turn(self, owner):
        for _ in self.channels:
            channel = self.channels[self._next]
            self._next = (self._next + 1) % len(self.channels)
            if channel._reply is not None and time.monotonic() >= channel._reply[1]:
                channel._reply = None
            if channel._pending is not None:
                command, channel._pending = channel._pending, None
                reply = owner(command)
                channel._reply = (reply, time.monotonic() + 2)
                return channel.slot
        return None
