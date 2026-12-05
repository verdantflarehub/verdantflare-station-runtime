"""Fixed, read-only force-upgrade ledger reader for Higgsfield 0.5.21.

Higgsfield 0.5.21 has no upgrade handover endpoint. Its gateway journal
(``<HIGGSFIELD_STATE_DIR>/jobs.sqlite3``, table ``jobs``, JSON column
``record``) is classified row by row. Only counts and per-stage tallies are
printed; record contents never leave the container.

Classification (verified against higgsfield_gateway/jobs.py at 0.5.21):
- terminal: status ``completed`` or ``failed`` (ignored);
- in-process: stage ``submitting`` (provider create call) or ``collecting``
  (result download and write);
- recoverable: stage ``submission_unknown`` (restart keeps it and later
  reconciliation uses the original request id), or ``remote_pending`` with a
  non-empty ``remote_id`` (status polling resumes by remote id);
- anything else is unverifiable.
"""
import importlib.metadata
import json
import os
from pathlib import Path
import sqlite3

VERSION = '0.5.21'
STATE_DIR = '/data/higgsfield'
IN_PROCESS = {'submitting', 'collecting'}
KNOWN_STAGES = IN_PROCESS | {'submission_unknown', 'remote_pending'}


def classify(record):
    if not isinstance(record, dict):
        return 'unverifiable', 'other'
    status, stage = record.get('status'), record.get('stage')
    if status in {'completed', 'failed'}:
        return 'terminal', None
    label = stage if stage in KNOWN_STAGES else 'other'
    if status != 'running':
        return 'unverifiable', label
    if stage in IN_PROCESS:
        return 'in_process', label
    if stage == 'submission_unknown':
        return 'recoverable', label
    remote = record.get('remote_id')
    if stage == 'remote_pending' and isinstance(remote, str) and remote.strip():
        return 'recoverable', label
    return 'unverifiable', label


def read_ledger(db):
    db.execute('BEGIN')
    rows = db.execute('SELECT record FROM jobs').fetchall()
    result = {'schema_version': 1, 'in_process': 0, 'recoverable': 0, 'unverifiable': 0, 'stages': {}}
    for (raw,) in rows:
        try:
            record = json.loads(raw)
        except (TypeError, ValueError):
            record = None
        kind, label = classify(record)
        if kind == 'terminal':
            continue
        result[kind] += 1
        result['stages'][label] = result['stages'].get(label, 0) + 1
    return result


def main():
    if importlib.metadata.version('verdantflare-video-higgsfield-gateway') != VERSION:
        raise ValueError('unavailable')
    command = Path('/proc/1/cmdline').read_bytes().rstrip(b'\0').split(b'\0')
    if len(command) != 3 or Path(os.fsdecode(command[0])).name not in {'python', 'python3', 'python3.11'} or command[1:] != [b'-m', b'higgsfield_gateway.runtime']:
        raise ValueError('unavailable')
    if os.environ.get('HIGGSFIELD_STATE_DIR', STATE_DIR) != STATE_DIR:
        raise ValueError('unavailable')
    path = Path(STATE_DIR) / 'jobs.sqlite3'
    if not path.is_file():
        raise ValueError('unavailable')
    with sqlite3.connect(path.as_uri() + '?mode=ro', uri=True, timeout=5) as db:
        db.execute('PRAGMA query_only=ON')
        result = read_ledger(db)
    print(json.dumps(result, sort_keys=True))


if __name__ == '__main__':
    try:
        main()
    except Exception:
        print('{"error":"ledger_unavailable"}')
