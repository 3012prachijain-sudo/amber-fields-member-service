import json
import os
from pathlib import Path
import tempfile
import unittest

from app.ingest import ingest_directory
from app.merge import find_identity_candidates, is_contactable, normalize_opt_out, priority_key, row_to_member, upsert_member
from app.storage import connect, initialize, lock_outcome_idempotency_key, transaction


class MergeTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.old_path = os.environ.get("DATABASE_PATH")
        os.environ["DATABASE_PATH"] = str(Path(self.temp.name) / "test.sqlite3")
        initialize()

    def tearDown(self):
        if self.old_path is None:
            os.environ.pop("DATABASE_PATH", None)
        else:
            os.environ["DATABASE_PATH"] = self.old_path
        self.temp.cleanup()

    @staticmethod
    def member(**changes):
        record = {
            "mbr_id": "SYNTH-1",
            "first_name": "Avery",
            "last_name": "Example",
            "phone": "(555) 010-0101",
            "care_manager": "Manager A",
            "risk_tier": 3,
            "open_gaps": ["GSD", "EED"],
            "outreach_opt_out": "N",
            "enrollment_status": "active",
        }
        record.update(changes)
        return record

    def test_opt_out_normalization_and_fail_closed_contactability(self):
        self.assertTrue(normalize_opt_out(" Y "))
        self.assertTrue(normalize_opt_out("TRUE"))
        self.assertFalse(normalize_opt_out("0"))
        self.assertFalse(is_contactable({"opted_out": None, "enrollment_status": "active", "phone": "555"})[0])
        self.assertFalse(is_contactable({"opted_out": False, "enrollment_status": "deceased", "phone": "555"})[0])

    def test_api_projection_marks_callable_member_correctly(self):
        with transaction() as conn:
            upsert_member(conn, "tenant-a", self.member(), "2026-12-10")
        with connect() as conn:
            row = conn.execute("SELECT * FROM members WHERE tenant_id='tenant-a'").fetchone()
        projected = row_to_member(row)
        self.assertTrue(projected["contactable"])
        self.assertEqual(projected["contact_block_reasons"], [])

    def test_reingest_is_idempotent_and_tenant_scoped(self):
        with transaction() as conn:
            self.assertEqual(upsert_member(conn, "tenant-a", self.member(), "2026-12-10"), "inserted")
        with transaction() as conn:
            self.assertEqual(upsert_member(conn, "tenant-a", self.member(), "2026-12-10"), "unchanged")
        with transaction() as conn:
            self.assertEqual(upsert_member(conn, "tenant-b", self.member(), "2026-12-10"), "inserted")
        with connect() as conn:
            self.assertEqual(conn.execute("SELECT count(*) FROM members").fetchone()[0], 2)

    def test_outcome_idempotency_locks_are_tenant_scoped_and_repeatable(self):
        with transaction() as conn:
            lock_outcome_idempotency_key(conn, "tenant-a", "same-key")
            lock_outcome_idempotency_key(conn, "tenant-a", "same-key")
            lock_outcome_idempotency_key(conn, "tenant-b", "same-key")
        with connect() as conn:
            self.assertEqual(
                conn.execute("SELECT count(*) FROM outcome_idempotency_locks").fetchone()[0],
                2,
            )

    def test_newest_event_wins_and_restrictive_safety_flags_are_sticky(self):
        with transaction() as conn:
            upsert_member(conn, "tenant-a", self.member(event_time="2026-12-10T00:00:00Z"), None)
        with transaction() as conn:
            upsert_member(
                conn, "tenant-a",
                self.member(event_time="2026-12-11T00:00:00Z", outreach_opt_out="Y", enrollment_status="deceased"),
                None,
            )
        with transaction() as conn:
            with self.assertRaisesRegex(ValueError, "stale_event"):
                upsert_member(
                    conn, "tenant-a",
                    self.member(event_time="2026-12-09T00:00:00Z", outreach_opt_out="N", enrollment_status="active"),
                    None,
                )
        with connect() as conn:
            row = conn.execute("SELECT opted_out, enrollment_status FROM members WHERE tenant_id='tenant-a'").fetchone()
        self.assertEqual(row["opted_out"], 1)
        self.assertEqual(row["enrollment_status"], "deceased")

    def test_hard_delete_tombstone_is_sticky_and_never_contactable(self):
        with transaction() as conn:
            upsert_member(conn, "tenant-a", self.member(event_time="2026-12-10T00:00:00Z"), None)
        with transaction() as conn:
            upsert_member(
                conn, "tenant-a",
                self.member(event_time="2026-12-11T00:00:00Z", hard_deleted=True),
                None,
            )
        with transaction() as conn:
            upsert_member(conn, "tenant-a", self.member(event_time="2026-12-12T00:00:00Z"), None)
        with connect() as conn:
            row = conn.execute("SELECT * FROM members WHERE tenant_id='tenant-a'").fetchone()
        self.assertTrue(row["hard_deleted"])
        self.assertFalse(is_contactable(dict(row))[0])

    def test_equal_timestamp_conflict_is_rejected(self):
        with transaction() as conn:
            upsert_member(conn, "tenant-a", self.member(event_time="2026-12-10T00:00:00Z"), None)
        with transaction() as conn:
            with self.assertRaisesRegex(ValueError, "conflicting_equal_event_time"):
                upsert_member(
                    conn, "tenant-a",
                    self.member(event_time="2026-12-10T00:00:00Z", first_name="Different"),
                    None,
                )

    def test_priority_orders_risk_then_gaps_then_staleness(self):
        candidates = [
            {"risk_tier": 3, "open_gaps": '["GSD"]', "last_contact_at": "2026-01-01", "record_id": "c"},
            {"risk_tier": 4, "open_gaps": '["GSD"]', "last_contact_at": "2026-12-01", "record_id": "b"},
            {"risk_tier": 4, "open_gaps": '["EED","GSD"]', "last_contact_at": None, "record_id": "a"},
        ]
        ordered = sorted(candidates, key=priority_key)
        self.assertEqual([row["record_id"] for row in ordered], ["a", "b", "c"])

    def test_nickname_matches_are_review_candidates_not_automatic_merges(self):
        with transaction() as conn:
            upsert_member(conn, "tenant-a", self.member(mbr_id="SYNTH-1", first_name="Bill", birth_year=1950), "2026-12-10")
            upsert_member(conn, "tenant-a", self.member(mbr_id="SYNTH-2", first_name="William", birth_year=1950), "2026-12-10")
        with connect() as conn:
            candidates = find_identity_candidates(conn, "tenant-a")
        self.assertEqual(len(candidates), 1)
        self.assertEqual(candidates[0]["confidence"], "review_required")
        self.assertEqual(len(candidates[0]["members"]), 2)

    def test_all_export_pages_ingest_repeatably(self):
        data_dir = Path(__file__).parents[1] / "data"
        first = ingest_directory(data_dir, "test-tenant")
        second = ingest_directory(data_dir, "test-tenant")
        self.assertEqual(first["inserted"], 115)
        self.assertEqual(second["inserted"], 0)
        self.assertEqual(second["unchanged"], 115)
        with connect() as conn:
            self.assertEqual(
                conn.execute("SELECT count(*) FROM members WHERE tenant_id='test-tenant'").fetchone()[0],
                115,
            )
            self.assertEqual(len(find_identity_candidates(conn, "test-tenant")), 2)


if __name__ == "__main__":
    unittest.main()
