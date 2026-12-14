import unittest

import rules
from apply_late import replace
from pipeline import Worker, merge


class Rules(unittest.TestCase):
    def test_volume(self):
        self.assertEqual(rules.volume(None, 500), 0)      # first reading
        self.assertEqual(rules.volume(500, 800), 300)
        self.assertEqual(rules.volume(800, 50), 50)       # restart

    def test_prb_units(self):
        self.assertEqual(rules.prb_percent("CHARLIE", "0.5"), 50)
        self.assertEqual(rules.prb_percent("BRAVO", "50"), 50)
        self.assertIsNone(rules.prb_percent("ALPHA", ""))

    def test_missing_row_breaks_a_run(self):
        self.assertEqual(rules.down_runs([0, 300]), [])                # 2 in a row is too short
        self.assertEqual(rules.down_runs([0, 300, 600, 1200]), [(0, 900)])
        self.assertEqual(rules.down_runs([0, 300, 900, 1200]), [])

    def test_overlap_on_one_site_merges(self):
        merged = rules.merge_by_site([("A-1", 0, 900), ("A-2", 600, 1200), ("A-3", 1200, 1800),
                                      ("B-1", 0, 900)])
        self.assertEqual([(i["site"], i["start"], i["end"]) for i in merged],
                         [("A", 0, 1200), ("A", 1200, 1800), ("B", 0, 900)])

    def test_planned_means_fully_inside(self):
        windows = [{"site": "A", "start": 0, "end": 900, "ticket": "T"}]
        self.assertEqual(rules.planned_ticket({"site": "A", "start": 0, "end": 900}, windows), "T")
        self.assertIsNone(rules.planned_ticket({"site": "A", "start": 600, "end": 1200}, windows))

    def test_maintenance_times_are_ist(self):
        self.assertEqual(rules.parse_ist("2026-12-08 05:30"), rules.parse_utc("2026-12-08T00:00:00Z"))


class Feed(unittest.TestCase):
    def test_late_duplicate_replaces_reading(self):
        worker = Worker({"A-1": "ALPHA"})
        worker.add("1,2026-12-07T00:00:00Z,A-1,100,10,1,0,1,300")
        worker.add("3,2026-12-07T00:05:00Z,A-1,900,10,1,0,1,300")
        worker.add("5,2026-12-07T00:05:00Z,A-1,400,10,1,0,1,300")
        worker.add("4,2026-12-07T00:05:00Z,A-1,700,10,1,0,1,300")
        worker.finalise(float("inf"))
        self.assertEqual((worker.stats["clean"], worker.stats["duplicates"], worker.stats["bytes"]),
                         (2, 2, 300))

    def test_late_rows_update_saved_totals(self):
        saved = ["1,2026-12-07T00:00:00Z,A-1,100,10,1,0,1,300",
                 "2,2026-12-07T00:10:00Z,A-1,50,10,1,0,1,300"]         # restarted in the gap
        late = ["9,2026-12-07T00:05:00Z,A-1,400,10,1,0,1,300"]

        def part(lines):
            worker = Worker({"A-1": "ALPHA"})
            for line in lines:
                worker.add(line)
            worker.finalise(float("inf"))
            return worker.result()

        base = merge([part(saved)])
        updated = replace(base, part(saved), part(saved + late))
        self.assertEqual(base["stats"]["bytes"], 0 + 50)
        self.assertEqual(updated["stats"]["bytes"], 0 + 300 + 50)


if __name__ == "__main__":
    unittest.main()
