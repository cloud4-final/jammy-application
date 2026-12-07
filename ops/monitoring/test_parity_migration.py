import unittest
from parity import migration_differences

def row(metric="pg_up", job="postgres", instance="db", **labels):
    return dict({"__name__":metric,"job":job,"instance":instance},**labels)

class MigrationParityTest(unittest.TestCase):
    def test_new_legacy_labels_and_approved_nats_cache(self):
        pg=row()
        stale=row("gnatsd_varz_http_req_stats_leafz","nats","endpoint",nats_server="js-a1")
        before,after,exempt = migration_differences([pg,stale],[dict(pg,site="jammy-a",target="postgres")],set())
        self.assertEqual((before,after),([],[]))
        self.assertEqual([e["__name__"] for e in exempt],["gnatsd_varz_http_req_stats_leafz"])

    def test_wrong_site_or_target_fails(self):
        pg=row()
        for site,target in [("jammy-b","postgres"),("jammy-a","db"),("jammy-a",None)]:
            with self.subTest(site=site,target=target), self.assertRaisesRegex(RuntimeError,"invalid new labels"):
                migration_differences([pg],[dict(pg,site=site,target=target)],set())

    def test_current_required_measurement_missing_still_fails(self):
        pg=row()
        nats=row("jetstream_stream_total_bytes","nats","endpoint",nats_server="js-main")
        before,after,exempt=migration_differences([pg,nats],[dict(pg,site="jammy-a",target="postgres")],set())
        self.assertEqual(before,[nats])
        self.assertEqual((after,exempt),([],[]))

    def test_db_session_volatility_requires_same_database_coverage(self):
        previous=row("pg_stat_activity_count",datname="jammy",state="idle",usename="pg1")
        current=row("pg_stat_activity_count",datname="jammy",state="active",usename="pg2",site="jammy-a",target="postgres")
        before,after,exempt=migration_differences([previous],[current],set())
        self.assertEqual((before,after),([],[]))
        self.assertEqual(len(exempt),2)
        before,after,exempt=migration_differences([previous],[dict(current,datname="postgres")],set())
        self.assertEqual(len(before),1)
        self.assertEqual(len(after),1)
        self.assertEqual(exempt,[])

if __name__=="__main__":
    unittest.main()
