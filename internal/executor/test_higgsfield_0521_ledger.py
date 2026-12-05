import json
import os
import sqlite3
import tempfile
import unittest

from higgsfield_0521_ledger import read_ledger


def ledger(rows):
    db = sqlite3.connect(':memory:')
    db.execute('CREATE TABLE jobs (id TEXT PRIMARY KEY, digest TEXT NOT NULL, record TEXT NOT NULL)')
    db.executemany('INSERT INTO jobs VALUES (?,?,?)',
                   [(str(i), 'd', row if isinstance(row, str) else json.dumps(row)) for i, row in enumerate(rows)])
    db.commit()
    db.execute('PRAGMA query_only=ON')
    return db


class HiggsfieldLedgerTest(unittest.TestCase):
    def test_classifies_rows_and_ignores_terminal_records(self):
        db = ledger([
            {'status': 'completed', 'stage': 'completed', 'remote_id': 'r1', 'prompt': 'secret'},
            {'status': 'failed', 'stage': 'media_rejected', 'remote_id': 'r2'},
            {'status': 'running', 'stage': 'submission_unknown', 'remote_id': None},
            {'status': 'running', 'stage': 'remote_pending', 'remote_id': 'r3'},
            {'status': 'running', 'stage': 'remote_pending', 'remote_id': 'r4'},
        ])
        self.assertEqual(read_ledger(db), {'schema_version': 1, 'in_process': 0, 'recoverable': 3, 'unverifiable': 0,
                                           'stages': {'submission_unknown': 1, 'remote_pending': 2}})
        with self.assertRaises(sqlite3.OperationalError):
            db.execute('DELETE FROM jobs')

    def test_submitting_and_collecting_are_in_process(self):
        db = ledger([
            {'status': 'running', 'stage': 'submitting', 'remote_id': None},
            {'status': 'running', 'stage': 'collecting', 'remote_id': 'r1'},
            {'status': 'running', 'stage': 'submission_unknown'},
        ])
        result = read_ledger(db)
        self.assertEqual((result['in_process'], result['recoverable'], result['unverifiable']), (2, 1, 0))
        self.assertEqual(result['stages'], {'submitting': 1, 'collecting': 1, 'submission_unknown': 1})

    def test_unknown_or_incomplete_records_are_unverifiable(self):
        db = ledger([
            {'status': 'running', 'stage': 'remote_pending', 'remote_id': None},
            {'status': 'running', 'stage': 'remote_pending', 'remote_id': ''},
            {'status': 'running', 'stage': 'new_stage', 'remote_id': 'r1'},
            {'status': 'running'},
            {'status': 'queued', 'stage': 'submission_unknown'},
            'not json',
            '[1,2]',
        ])
        result = read_ledger(db)
        self.assertEqual((result['in_process'], result['recoverable'], result['unverifiable']), (0, 0, 7))
        self.assertEqual(result['stages'], {'remote_pending': 2, 'other': 4, 'submission_unknown': 1})

    def test_output_never_contains_record_contents(self):
        db = ledger([{'status': 'running', 'stage': 'Sensitive prompt text', 'remote_id': 'remote-secret', 'prompt': 'p'}])
        encoded = json.dumps(read_ledger(db))
        for leaked in ('Sensitive', 'remote-secret', 'prompt'):
            self.assertNotIn(leaked, encoded)

    def test_missing_table_fails_closed(self):
        db = sqlite3.connect(':memory:')
        with self.assertRaises(sqlite3.OperationalError):
            read_ledger(db)

    def test_read_only_file_connection(self):
        with tempfile.TemporaryDirectory() as root:
            path = os.path.join(root, 'jobs.sqlite3')
            with sqlite3.connect(path) as db:
                db.execute('CREATE TABLE jobs (id TEXT PRIMARY KEY, digest TEXT NOT NULL, record TEXT NOT NULL)')
                db.execute('INSERT INTO jobs VALUES (?,?,?)', ('1', 'd', json.dumps({'status': 'running', 'stage': 'submitting'})))
            db.close()
            from pathlib import Path
            ro = sqlite3.connect(Path(path).as_uri() + '?mode=ro', uri=True, timeout=5)
            try:
                self.assertEqual(read_ledger(ro)['in_process'], 1)
                ro.rollback()
                with self.assertRaises(sqlite3.OperationalError):
                    ro.execute('DELETE FROM jobs')
            finally:
                ro.close()


if __name__ == '__main__':
    unittest.main()
