"""Bounded example application state; this is not Rockstream recovery storage."""

import json
import os
import sqlite3
import stat

MAX_ROW_ORDINAL = 9


class Client:
    def __init__(self, directory, binding, members):
        if (type(binding) is not str or not binding or len(binding.encode()) > 1024
                or type(members) not in (tuple, list)
                or tuple(members) not in (('sales',), ('view',), ('orders', 'balances'))):
            raise ValueError('invalid registration')
        mode = os.stat(directory).st_mode
        if not stat.S_ISDIR(mode) or stat.S_IMODE(mode) != 0o700:
            raise ValueError('application directory must be private')
        self.binding, self.members, self.pending = binding, tuple(members), None
        path = os.path.join(directory, 'application.sqlite3')
        fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600) if not os.path.exists(path) else None
        if fd is not None:
            os.close(fd)
        if not stat.S_ISREG(os.lstat(path).st_mode) or stat.S_IMODE(os.stat(path).st_mode) != 0o600:
            raise ValueError('application database must be private')
        self.db = sqlite3.connect(path)
        with self.db:
            self.db.execute('CREATE TABLE IF NOT EXISTS metadata (id INTEGER PRIMARY KEY CHECK(id=1), binding TEXT NOT NULL, members TEXT NOT NULL, sequence INTEGER, cut INTEGER, xid INTEGER, snapshot INTEGER, transcript TEXT, cursor TEXT)')
            self.db.execute('CREATE TABLE IF NOT EXISTS bag (member TEXT NOT NULL, cells TEXT NOT NULL, weight INTEGER NOT NULL, PRIMARY KEY(member, cells))')
            self.db.execute('INSERT OR IGNORE INTO metadata (id, binding, members) VALUES (1, ?, ?)', (binding, json.dumps(self.members)))
            stored = self.db.execute('SELECT binding, members FROM metadata WHERE id=1').fetchone()
        if stored != (binding, json.dumps(self.members)):
            self.db.close()
            raise ValueError('registration binding mismatch')

    def close(self):
        self.db.close()

    @property
    def cursor(self):
        return self.db.execute('SELECT cursor FROM metadata WHERE id=1').fetchone()[0]

    @property
    def position(self):
        sequence, cut = self.db.execute(
            'SELECT sequence, cut FROM metadata WHERE id=1'
        ).fetchone()
        return None if sequence is None else (sequence, cut)

    def bag(self, member):
        if member not in self.members:
            raise ValueError('unknown member')
        return {tuple(json.loads(cells)): weight for cells, weight in
                self.db.execute('SELECT cells, weight FROM bag WHERE member=?', (member,))}

    def frame(self, value):
        keys = {'kind', 'snapshot', 'sequence', 'cut', 'xid', 'ordinal', 'rows',
                'token', 'member', 'binding', 'last'}
        if (type(value) is not dict or set(value) != keys
                or value['kind'] not in ('begin', 'rows', 'end')
                or type(value['snapshot']) is not bool or type(value['last']) is not bool
                or any(type(value[k]) is not int or not 0 <= value[k] <= 2**63 - 1
                       for k in ('sequence', 'cut', 'xid', 'ordinal'))
                or type(value['rows']) is not list or len(value['rows']) > 8
                or type(value['token']) is not str or not value['token']
                or len(value['token']) > 1024 or value['binding'] != self.binding):
            raise ValueError('invalid frame')
        kind = value['kind']
        if kind == 'begin':
            stage = 'A'
        elif kind == 'end':
            stage = 'e'
        elif 1 <= value['ordinal'] <= MAX_ROW_ORDINAL:
            stage = chr(ord('A') + value['ordinal'])
        else:
            raise ValueError('invalid frame ordinal')
        token = value['token']
        if (len(token) != 65 or not token.isascii() or token[0] != stage
                or any(c not in '0123456789abcdef' for c in token[1:])):
            raise ValueError('invalid frame token')
        identity = (value['sequence'], value['cut'], value['xid'], value['snapshot'])
        if kind == 'begin':
            if self.pending is not None or value['ordinal'] != 0 or value['rows'] or value['member'] is not None or value['last']:
                raise ValueError('invalid begin')
            previous = self.db.execute('SELECT sequence, cut, xid, snapshot FROM metadata WHERE id=1').fetchone()
            replay = previous[0] is not None and identity == previous
            if previous[0] is None:
                if not value['snapshot']:
                    raise ValueError('snapshot required')
            elif not replay and (value['snapshot'] or identity[0] != previous[0] + 1 or identity[1] <= previous[1]):
                raise ValueError('invalid position')
            self.pending = {'identity': identity, 'ordinal': 1, 'finished': set(), 'edits': [], 'replay': replay}
            return None
        p = self.pending
        if p is None or p['identity'] != identity or value['ordinal'] != p['ordinal']:
            raise ValueError('missing or reordered frame')
        if kind == 'rows':
            member = value['member']
            if (len(p['finished']) >= len(self.members) or member != self.members[len(p['finished'])]
                    or (not value['rows'] and not value['last'])):
                raise ValueError('invalid member')
            edits = []
            for row in value['rows']:
                if (type(row) is not list or not 2 <= len(row) <= 9
                        or type(row[-1]) is not int or not -(2**63) < row[-1] < 2**63 or row[-1] == 0
                        or any(not (cell is None or type(cell) is str or
                                   (type(cell) is int and -(2**63) <= cell < 2**63)) for cell in row[:-1])):
                    raise ValueError('invalid row')
                cells = json.dumps(row[:-1], ensure_ascii=True, separators=(',', ':'))
                if len(cells) > 1024:
                    raise ValueError('row too large')
                edits.append((member, cells, row[-1]))
            if len(p['edits']) + len(edits) > 64:
                raise ValueError('too many edits')
            p['edits'].extend(edits)
            if value['last']:
                p['finished'].add(member)
            p['ordinal'] += 1
            return None
        if value['member'] is not None or value['last'] or value['rows'] or p['finished'] != set(self.members):
            raise ValueError('incomplete envelope')
        transcript = json.dumps(p['edits'], ensure_ascii=True, separators=(',', ':'))
        with self.db:
            if p['replay']:
                if self.db.execute('SELECT transcript, cursor FROM metadata WHERE id=1').fetchone() != (transcript, value['token']):
                    raise ValueError('conflicting replay')
            else:
                for member, cells, change in p['edits']:
                    old = self.db.execute('SELECT weight FROM bag WHERE member=? AND cells=?', (member, cells)).fetchone()
                    weight = (old[0] if old else 0) + change
                    if not 0 <= weight < 2**63:
                        raise ValueError('invalid multiplicity')
                    if weight:
                        self.db.execute('INSERT OR REPLACE INTO bag VALUES (?, ?, ?)', (member, cells, weight))
                    else:
                        self.db.execute('DELETE FROM bag WHERE member=? AND cells=?', (member, cells))
                if self.db.execute('SELECT COUNT(*) FROM bag').fetchone()[0] > 32:
                    raise ValueError('too many result rows')
                self._commit_new_unit(identity)
            self.db.execute('UPDATE metadata SET sequence=?, cut=?, xid=?, snapshot=?, transcript=?, cursor=? WHERE id=1',
                            (*identity, transcript, value['token']))
        self.pending = None
        return value['token']

    def _commit_new_unit(self, identity):
        """Optional application state update inside the bag/cursor transaction.

        Only distinct complete units reach this boundary. Implementations must
        use this connection, not commit independently, and raise on failure.
        """
