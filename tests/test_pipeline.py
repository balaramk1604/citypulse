"""Automated checks:  python -m unittest discover -s tests -v"""
import tempfile
import unittest

from citypulse import validation as V
from citypulse.config import Workspace
from citypulse.generate import generate
from citypulse.governance import authorise
from citypulse.pipeline import run_pipeline
from citypulse.warehouse import connect

GPS = {"event_id": "G1", "trip_id": "T000001", "vehicle_id": "veh-7", "latitude": 12.9,
       "longitude": 77.6, "speed_kmph": 10, "heading": 5, "device_id": "D", "schema_version": "1.0",
       "event_time": "2026-12-01T10:00:00", "publish_time": "2026-12-01T10:00:05"}


class ContractTests(unittest.TestCase):
    def test_identifiers_are_normalised(self):
        self.assertEqual(V.validate_gps(GPS)[0]["vehicle_id"], "V0007")
        self.assertEqual(V.normalise_id("trip", "trp-000012"), "T000012")

    def test_bad_records_get_reason_codes(self):
        cases = [({"latitude": 999}, "COORDINATES_OUT_OF_RANGE"), ({"speed_kmph": -1}, "SPEED_OUT_OF_RANGE"),
                 ({"schema_version": "9"}, "UNSUPPORTED_SCHEMA_VERSION"), ({"event_time": "x"}, "BAD_TIMESTAMP")]
        for change, reason in cases:
            self.assertEqual(V.validate_gps({**GPS, **change})[1], reason)

    def test_analytics_role_cannot_touch_raw(self):
        self.assertFalse(authorise("sa-analytics", "SELECT * FROM raw.records")[0])
        self.assertFalse(authorise("sa-analytics", "DELETE FROM mart.fact_trip")[0])
        self.assertTrue(authorise("sa-analytics", "SELECT * FROM mart.fact_trip")[0])


class EndToEndTest(unittest.TestCase):
    def test_counts_balance_and_marts_publish(self):
        with tempfile.TemporaryDirectory() as tmp:
            ws = Workspace(tmp)
            generate(ws, trips=1500, gps=3000)
            run_pipeline(ws, verbose=False)
            con = connect(ws)
            unaccounted = con.execute("SELECT SUM(received - accepted - rejected - duplicate) "
                                      "FROM audit.processing_runs").fetchone()[0]
            trips = con.execute("SELECT COUNT(*) FROM mart.fact_trip").fetchone()[0]
            con.close()
            self.assertEqual(unaccounted, 0)
            self.assertGreater(trips, 1400)


if __name__ == "__main__":
    unittest.main()
