"""Hunting indicator list attached to the data source catalog."""

from __future__ import annotations

_MAGIC = b"S20H"
_SIZE_BUDGET = 60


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
    pos = {}
    neg = {}
    for item in samples:
        bag = pos if int(item.get("y", 0)) == 1 else neg
        for raw in item["indicators"]:
            code = int(raw)
            bag[code] = bag.get(code, 0) + 1
    # Keep codes that mark positive samples: seen in positives more than
    # once, and more often than in negatives. Codes shared with negative
    # samples only waste budget and raise false positives.
    ranked = sorted(
        (code for code in pos if pos[code] >= 2 and pos[code] > neg.get(code, 0)),
        key=lambda code: (neg.get(code, 0) - pos[code], code),
    )
    if not ranked:
        ranked = sorted(pos, key=lambda code: (neg.get(code, 0) - pos[code], code))
    keep = []
    for code in ranked:
        trial = sorted(keep + [code])
        if len(serialize({"keep": trial})) > _SIZE_BUDGET:
            continue
        keep = trial
    return {"keep": keep}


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
