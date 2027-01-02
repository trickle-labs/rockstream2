"""Disposable #873 Sales condition monitor; no network or engine authority.

The caller is an authenticated, trusted MS-147 Sales transport supervisor.
Opaque cursor and binding tags are checked structurally, not independently
HMAC-verified here (the signing key belongs to the writer). The supervisor
must not supply cached or fabricated responses to the live application path.
"""
from __future__ import annotations

import argparse
from dataclasses import dataclass, field
import hashlib
import json
import tempfile
import time

from native_ms140_app import Client

RULE = 'v1:West revenue(cents)>2900;absent=clear'
MAX_COUNT = 2**63 - 1
MAX_SALES_ROWS = 16
MAX_FRAMES = 6  # begin + at most 4 pages of 8 signed rows + end
MAX_EPISODE_SECONDS = 20
MAX_RESPONSE_BYTES = 8192  # enforced by the trusted transport before JSON decoding


def sales_row(cells, weight, *, signed=False):
    """Mirror the fixed Sales wire schema, never coerce a wrong field."""
    if (len(cells) != 3 or type(cells[0]) is not str
            or len(cells[0]) > 32 or len(cells[0].encode()) > 32 or '\x00' in cells[0]
            or type(cells[1]) is not int or not 1 <= cells[1] <= 31
            or type(cells[2]) is not str or not 1 <= len(cells[2]) <= 40
            or type(weight) is not int or weight not in ((-1, 1) if signed else (1,))):
        raise ValueError('invalid Sales row')
    try:
        cents = int(cells[2])
    except ValueError:
        raise ValueError('invalid Sales cents') from None
    if str(cents) != cells[2] or not -2**127 <= cents < 2**127:
        raise ValueError('invalid Sales cents')
    return cents


def checked_increment(count, increment):
    if increment not in (0, 1) or type(count) is not int or not 0 <= count <= MAX_COUNT - increment:
        raise ValueError('condition counter overflow')
    return count + increment


class ConditionClient(Client):
    """One immutable binding and rule; counts are local, not Rockstream history."""

    def __init__(self, directory, binding):
        if (type(binding) is not str or not binding.startswith('v1.sales.')
                or len(binding) != len('v1.sales.') + 64
                or any(c not in '0123456789abcdef' for c in binding[len('v1.sales.'):])):
            raise ValueError('invalid Sales binding')
        super().__init__(directory, binding, ('sales',))
        try:
            with self.db:
                self.db.execute(
                    'CREATE TABLE IF NOT EXISTS condition (id INTEGER PRIMARY KEY CHECK(id=1),'
                    ' rule TEXT NOT NULL, invalidated INTEGER NOT NULL,'
                    ' baseline_sequence INTEGER, baseline_cut INTEGER, baseline_active INTEGER,'
                    ' active INTEGER, openings INTEGER, resolutions INTEGER)'
                )
                old = self._state()
                if old is None:
                    if self.position is not None or self.cursor is not None or self.bag('sales'):
                        raise ValueError('condition image missing; new grant and snapshot required')
                    self.db.execute('INSERT INTO condition (id, rule, invalidated) VALUES (1, ?, 0)',
                                    (RULE,))
                else:
                    self._check_state(old)
        except BaseException:
            self.close()
            raise

    def _state(self):
        return self.db.execute(
            'SELECT rule, invalidated, baseline_sequence, baseline_cut, baseline_active,'
            ' active, openings, resolutions FROM condition WHERE id=1'
        ).fetchone()

    def _active(self):
        bag = self.bag('sales')
        if len(bag) > MAX_SALES_ROWS:
            raise ValueError('too many Sales regions')
        regions = set()
        west = None
        for cells, weight in bag.items():
            cents = sales_row(cells, weight)
            if cells[0] in regions:
                raise ValueError('duplicate Sales region')
            regions.add(cells[0])
            if cells[0] == 'West':
                west = cents
        return int(west is not None and west > 2900)

    def _check_state(self, state):
        rule, invalidated, sequence, cut, baseline_active, active, openings, resolutions = state
        if rule != RULE or invalidated not in (0, 1):
            raise ValueError('incompatible condition image')
        if self.position is None:
            if (any(v is not None for v in state[2:]) or self.cursor is not None
                    or self.bag('sales')):
                raise ValueError('incomplete condition image')
            return
        if (any(type(v) is not int for v in state[2:]) or self.cursor is None
                or not 1 <= sequence <= self.position[0] <= MAX_COUNT
                or not 0 <= cut <= self.position[1] <= MAX_COUNT
                or baseline_active not in (0, 1) or active != self._active()
                or not 0 <= openings <= MAX_COUNT or not 0 <= resolutions <= MAX_COUNT
                or openings + resolutions > self.position[0] - sequence
                or openings - resolutions != active - baseline_active):
            raise ValueError('inconsistent condition image; new grant and snapshot required')

    def invalidate(self):
        """A known/unproven gap is terminal for this local image, across reopen."""
        self.pending = None
        with self.db:
            self.db.execute('UPDATE condition SET invalidated=1 WHERE id=1')

    def frame(self, value):
        state = self._state()
        if state is None or state[1] != 0:
            raise ValueError('coverage unknown; new grant and snapshot required')
        try:
            if type(value) is dict and value.get('kind') == 'begin':
                self._check_state(state)
            if type(value) is dict and value.get('kind') == 'rows':
                rows, ordinal, last = value.get('rows'), value.get('ordinal'), value.get('last')
                if (type(rows) is not list or len(rows) > 8 or type(last) is not bool
                        or type(ordinal) is not int or not 1 <= ordinal <= 4
                        or (not last and (len(rows) != 8 or ordinal == 4))
                        or (not rows and ordinal != 1)):
                    raise ValueError('invalid Sales page')
                previous = None
                if self.pending is not None and self.pending['edits']:
                    previous = tuple(json.loads(self.pending['edits'][-1][1]))
                for row in rows:
                    if type(row) is not list or len(row) != 4:
                        raise ValueError('invalid Sales edit')
                    sales_row(row[:-1], row[-1], signed=True)
                    key = tuple(row[:-1])
                    if (previous is not None and key <= previous
                            or value.get('snapshot') is True and row[-1] != 1):
                        raise ValueError('noncanonical Sales delta')
                    previous = key
                if self.pending is not None and len(self.pending['edits']) + len(rows) > 32:
                    raise ValueError('too many Sales edits')
            if type(value) is dict and (value.get('sequence') == 0 or value.get('cut') == 0):
                raise ValueError('invalid Sales position')
            return super().frame(value)
        except (ValueError, UnicodeError):
            self.invalidate()
            raise

    def _commit_new_unit(self, identity):
        sequence, cut, _, snapshot = identity
        rule, invalidated, base_seq, base_cut, base_active, old_active, opened, resolved = self._state()
        if rule != RULE or invalidated:
            raise ValueError('coverage unknown')
        active = self._active()
        if snapshot:
            if base_seq is not None or self.position is not None:
                raise ValueError('unexpected condition baseline')
            base_seq, base_cut, base_active = sequence, cut, active
            opened = resolved = 0
        else:
            if base_seq is None or old_active not in (0, 1):
                raise ValueError('condition baseline missing')
            opened = checked_increment(opened, int(old_active == 0 and active == 1))
            resolved = checked_increment(resolved, int(old_active == 1 and active == 0))
        self.db.execute(
            'UPDATE condition SET baseline_sequence=?, baseline_cut=?, baseline_active=?,'
            ' active=?, openings=?, resolutions=? WHERE id=1',
            (base_seq, base_cut, base_active, active, opened, resolved)
        )

    def _report(self, *, caught_up):
        state = self._state()
        self._check_state(state)
        if state[1] or self.position is None:
            return {'coverage': 'UNKNOWN', 'freshness': 'UNAVAILABLE'}
        _, _, start_sequence, start_cut, _, active, opened, resolved = state
        sequence, cut = self.position
        return {
            'rule': RULE, 'condition': 'OPEN' if active else 'CLEAR',
            'coverage': 'COMPLETE_THROUGH_CUT',
            'before_baseline': 'UNKNOWN',
            'baseline': {'sequence': start_sequence, 'cut': start_cut},
            'position': {'sequence': sequence, 'cut': cut},
            'freshness': 'CURRENT_AT_PULL' if caught_up else 'COMMITTED_CUT_ONLY',
            'openings': opened, 'resolutions': resolved,
            'sales': [list(cells) + [weight] for cells, weight in sorted(self.bag('sales').items())],
        }


@dataclass(frozen=True)
class Observation:
    report: dict
    # The opaque receipt is for the trusted supervisor only, never the display.
    ack_token: str | None = field(default=None, repr=False)


def unavailable(reason):
    return Observation({'coverage': 'UNKNOWN', 'freshness': 'UNAVAILABLE', 'reason': reason})


def token_shape(token, stages):
    return (type(token) is str and len(token) == 65 and token[0] in stages
            and all(c in '0123456789abcdef' for c in token[1:]))


def observe_unit(client, pull, start_token):
    """One bounded authenticated pull episode; caller owns Ack/retry and grant.

    On a transport interruption discard only unfinished frames. On any server
    refusal, missing position or malformed response stop this image permanently;
    a new binding/private directory and snapshot are required for new coverage.
    No old data is displayed when current authorization cannot be established.
    The single-owner supervisor must implement pull(token, remaining_seconds,
    max_response_bytes), enforce the timeout and serialized response size before
    decoding, and return one authentic response or raise a transport error.
    """
    if client._state()[1]:
        return unavailable('new grant and snapshot required')
    client.pending = None
    token = start_token
    deadline = time.monotonic() + MAX_EPISODE_SECONDS
    try:
        if not token_shape(token, 'he'):
            raise ValueError('invalid start cursor')
        for index in range(MAX_FRAMES):
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError('pull episode deadline')
            value = pull(token, remaining, MAX_RESPONSE_BYTES)
            if time.monotonic() >= deadline:
                raise TimeoutError('pull episode deadline')
            if value == {'status': 'current'}:
                if index != 0 or client.cursor != token or client.position is None:
                    raise ValueError('current without exact local cursor')
                return Observation(client._report(caught_up=True))
            if type(value) is not dict or 'error' in value or 'status' in value:
                raise ValueError('delivery denied or ended')
            end = client.frame(value)
            token = value['token']
            if end is not None:
                return Observation(client._report(caught_up=False), end)
        raise ValueError('delivery frame limit exceeded')
    except (ConnectionError, TimeoutError, EOFError, StopIteration):
        client.pending = None
        return unavailable('disconnected; same-grant coverage not yet confirmed')
    except (ValueError, UnicodeError, KeyError, TypeError):
        client.invalidate()
        return unavailable('unproven coverage; new grant and snapshot required')


def _demo_unit(sequence, cut, rows, *, snapshot=False, binding='v1.sales.' + '1' * 64):
    """Synthetic responses for the offline demonstration only; never credentials."""
    identity = dict(sequence=sequence, cut=cut, xid=0 if snapshot else sequence,
                    snapshot=snapshot, binding=binding)
    for kind, ordinal, member, edits, last, stage in (
        ('begin', 0, None, [], False, 'A'),
        ('rows', 1, 'sales', sorted(rows), True, 'B'),
        ('end', 2, None, [], False, 'e'),
    ):
        tag = hashlib.sha256(f'{binding}:{sequence}:{ordinal}'.encode()).hexdigest()
        yield dict(identity, kind=kind, ordinal=ordinal, member=member, rows=edits,
                   last=last, token=stage + tag)


def offline_demo():
    # Literal committed Sales changes from the illustrative #873 history.
    changes = (
        [['North', 1, '1000', 1]],
        [['North', 1, '1000', -1], ['West', 2, '3000', 1]],
        [['West', 2, '3000', -1], ['West', 2, '2850', 1]],
        [['West', 2, '2850', -1], ['West', 1, '1850', 1]],
        [['West', 1, '1850', -1], ['West', 2, '2350', 1]],
    )
    print('OFFLINE synthetic delivery — no PostgreSQL, Silo or live grant')
    with tempfile.TemporaryDirectory() as directory:
        client = ConditionClient(directory, 'v1.sales.' + '1' * 64)
        token = 'h' + '0' * 64
        try:
            for step, edits in enumerate(changes):
                frames = iter(_demo_unit(step + 1, 10 + step, edits, snapshot=step == 0))
                result = observe_unit(client, lambda *_: next(frames), token)
                if result.ack_token is None:
                    raise ValueError('offline demo failed to commit a unit')
                token = result.ack_token
                print(json.dumps(result.report, sort_keys=True))
            print('Endpoint sampler (seed, 2, 4): 0 openings; complete synthetic history: '
                  f"{result.report['openings']} opening, {result.report['resolutions']} resolution")
        finally:
            client.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--offline-demo', action='store_true', required=True)
    parser.parse_args()
    offline_demo()


if __name__ == '__main__':
    main()
