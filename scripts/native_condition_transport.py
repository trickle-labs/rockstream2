"""Bounded single-owner fixture pipe transport for the #873 live example."""
import json
import signal
import time

from native_condition_monitor import MAX_EPISODE_SECONDS, MAX_RESPONSE_BYTES


def exchange(child, command, remaining_seconds, max_response_bytes):
    """One request; refuse incomplete/oversized replies before JSON decoding.

    A real timeout or I/O failure leaves the pipe's request outcome unknown.
    The fixture must stop rather than dispatch another command on that pipe.
    """
    if (not isinstance(command, str) or not command or
            '\n' in command or '\r' in command or
            not 0 < remaining_seconds <= MAX_EPISODE_SECONDS or
            type(max_response_bytes) is not int or
            not 0 < max_response_bytes <= MAX_RESPONSE_BYTES):
        raise ValueError('invalid fixture transport limit')
    if signal.getitimer(signal.ITIMER_REAL) != (0.0, 0.0):
        raise RuntimeError('another fixture deadline is active')

    def expired(*_):
        raise TimeoutError('fixture pull deadline')

    deadline = time.monotonic() + remaining_seconds
    previous_handler = signal.signal(signal.SIGALRM, expired)
    try:
        left = deadline - time.monotonic()
        if left <= 0:
            raise TimeoutError('fixture pull deadline')
        signal.setitimer(signal.ITIMER_REAL, left)
        child.stdin.write(command + '\n')
        child.stdin.flush()
        line = child.stdout.readline(max_response_bytes + 1)
        if time.monotonic() >= deadline:
            raise TimeoutError('fixture pull deadline')
        if not line.endswith('\n') or len(line.encode('utf-8')) > max_response_bytes:
            raise ConnectionError('missing, truncated or oversized fixture response')
        value = json.loads(line)
        if time.monotonic() >= deadline:
            raise TimeoutError('fixture pull deadline')
        return value, len(command.encode('utf-8')) + 1, len(line.encode('utf-8'))
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous_handler)
