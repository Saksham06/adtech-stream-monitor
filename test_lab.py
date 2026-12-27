import unittest
import run


class Checks(unittest.TestCase):
    def test_no_click(self):
        self.assertEqual(run.classify(200, 0, 1), "attribution_gap")

    def test_no_activity(self):
        self.assertEqual(run.classify(0, 0, 0), "ok")

    def test_bad_input(self):
        self.assertEqual(run.classify(1, 2, 0), "invalid")

    def test_crash_recovery(self):
        import tempfile
        import os
        with tempfile.TemporaryDirectory() as root:
            path = os.path.join(root, "state.db")
            db = run.open_state(path, "a")
            payload = b'["1","2",1,20,3,0]'
            db.execute("CREATE TRIGGER crash BEFORE UPDATE ON checkpoint BEGIN SELECT RAISE(ABORT,'stop'); END")
            with self.assertRaises(run.sqlite3.IntegrityError):
                run.apply(db, 0, payload)
            self.assertEqual(db.execute("SELECT count(*) FROM ads").fetchone()[0], 0)
            db.execute("DROP TRIGGER crash")
            self.assertEqual(run.apply(db, 0, payload), "inserted")
            db.close()
            db = run.open_state(path, "a")
            self.assertEqual(run.apply(db, 0, payload), "redelivery")
            with self.assertRaises(ValueError):
                run.apply(db, 2, payload)
            self.assertEqual(run.position(db), 1)
            db.close()

    def test_conflict_is_quarantined(self):
        rows = [[str(i), "936", 1, 20, 2, 1] for i in range(30)]
        db = run.open_state(":memory:", "test")
        messages = run.scenario(rows)
        run.apply(db, 0, messages[0])
        with self.assertRaises(ValueError):
            run.reconcile(db, rows)
        for i, payload in enumerate(messages[1:], 1):
            run.apply(db, i, payload)
        self.assertEqual(run.reconcile(db, rows), dict(inserted=30, duplicate=25,
                         corrected=1, conflict=1, invalid=1, malformed=1, stale=1))
        db.close()

    def test_bad_values(self):
        db = run.open_state(":memory:", "test")
        for i, payload in enumerate([b'["1","2",true,1,0,1]', b'null', b'{}', b'["1","2",1,-1,0,1]']):
            self.assertEqual(run.apply(db, i, payload), "malformed")
        self.assertEqual(run.classify(-1, 0, 1), "invalid")
        db.close()
