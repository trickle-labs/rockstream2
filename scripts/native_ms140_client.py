"""Staged sales client for the MS-140 discriminator; never log tokens."""


class Client:
    def __init__(self, binding):
        if type(binding) is not str or not binding:
            raise ValueError("invalid binding")
        self.binding = binding
        self.bag = {}
        self.cursor = None
        self.boundary = None
        self.pending = None
        self.previous = {}

    def discard(self):
        self.pending = None

    def frame(self, frame, expected, snapshot):
        keys = {'kind', 'snapshot', 'sequence', 'cut', 'xid', 'ordinal', 'rows', 'token', 'binding', 'member', 'last'}
        if (type(frame) is not dict or set(frame) != keys or frame['snapshot'] is not snapshot
                or any(type(frame[k]) is not int or frame[k] < 0
                       for k in ('sequence', 'cut', 'xid', 'ordinal'))
                or frame['binding'] != self.binding or type(frame['last']) is not bool
                or type(frame['rows']) is not list
                or type(frame['token']) is not str or not frame['token']):
            raise AssertionError('invalid delivery frame')
        identity = (frame['sequence'], frame['cut'], frame['xid'])
        if identity != expected or frame['kind'] not in ('begin', 'rows', 'end'):
            raise AssertionError('wrong delivery identity or kind')
        if frame['kind'] == 'begin':
            if self.pending is not None or frame['ordinal'] != 0 or frame['rows'] or frame['member'] is not None or frame['last']:
                raise AssertionError('invalid begin')
            replay = identity == self.boundary
            if self.boundary is not None and not replay and identity[0] != self.boundary[0] + 1:
                raise AssertionError('nonconsecutive boundary')
            old = self.previous if replay else self.bag
            self.pending = [identity, 1, {} if snapshot else dict(old), None, replay, False]
            return None
        if (self.pending is None or self.pending[3] is not None or identity != self.pending[0]
                or frame['ordinal'] != self.pending[1]):
            raise AssertionError('missing or reordered frame')
        self.pending[1] += 1
        if frame['kind'] == 'rows':
            if (len(frame['rows']) > 8 or frame['member'] != 'sales'
                    or self.pending[5] or not frame['last']):
                raise AssertionError('invalid rows frame')
            self.pending[5] = True
            for row in frame['rows']:
                if (type(row) is not list or len(row) != 4 or type(row[0]) is not str
                        or type(row[1]) is not int or row[1] <= 0
                        or type(row[2]) is not str or not row[2].lstrip('-').isdigit()
                        or type(row[3]) is not int or row[3] == 0):
                    raise AssertionError('invalid sales row')
                key = tuple(row[:3])
                count = self.pending[2].get(key, 0) + row[3]
                if count < 0:
                    raise AssertionError('negative multiplicity')
                if count:
                    self.pending[2][key] = count
                else:
                    self.pending[2].pop(key, None)
            return None
        if frame['rows'] or not self.pending[5] or frame['member'] is not None or frame['last']:
            raise AssertionError('end contains rows')
        self.pending[3] = frame['token']
        return frame['token']

    def commit(self, token, expected_bag):
        if (self.pending is None or self.pending[3] is None or token != self.pending[3]
                or self.pending[2] != expected_bag):
            raise AssertionError('delivery differs from independent bag')
        if not self.pending[4]:
            self.previous = self.bag
            self.bag = self.pending[2]
        self.boundary = self.pending[0]
        self.cursor = token
        self.pending = None
