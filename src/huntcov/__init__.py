"""Hunting indicator list attached to the data source catalog."""

from __future__ import annotations

_MAGIC = b"S20H"
_MIN_KEEP = 6


def _push(value, sink):
    while True:
        chunk = value & 0x7F
        value >>= 7
        if value:
            sink.append(chunk | 0x80)
        else:
            sink.append(chunk)
            return


def _pull(data, cursor):
    shift = 0
    value = 0
    while True:
        byte = data[cursor]
        cursor += 1
        value |= (byte & 0x7F) << shift
        if not byte & 0x80:
            return value, cursor
        shift += 7


def fit(samples):
    if not samples:
        raise ValueError("samples are required")
    support = {}
    for item in samples:
        for raw in item["indicators"]:
            code = int(raw)
            support[code] = support.get(code, 0) + 1
    span = max(support) + 1 if support else 0
    limit = span // 8
    if limit < _MIN_KEEP:
        limit = _MIN_KEEP
    ranked = sorted(support, key=lambda code: (-support[code], code))
    return {"keep": sorted(ranked[:limit])}


def score(model, queries):
    keep = set(model["keep"])
    out = []
    for query in queries:
        flag = 0.0
        for raw in query["indicators"]:
            if int(raw) in keep:
                flag = 1.0
                break
        out.append(flag)
    return out


def serialize(model):
    keep = model["keep"]
    sink = list(_MAGIC)
    _push(len(keep), sink)
    previous = 0
    for code in keep:
        _push(code - previous, sink)
        previous = code
    return bytes(sink)


def deserialize(data):
    if len(data) < 5 or data[:4] != _MAGIC:
        raise ValueError("bad payload header")
    count, cursor = _pull(data, 4)
    keep = []
    previous = 0
    for _ in range(count):
        delta, cursor = _pull(data, cursor)
        previous += delta
        keep.append(previous)
    if cursor != len(data):
        raise ValueError("bad payload length")
    return {"keep": keep}
