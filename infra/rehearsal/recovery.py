"""Destructive fault injection. Only mounted by the isolated P4 bootstrap service."""
from uuid import uuid4

from src.load.wap import ADVISORY_LOCK_KEY, connect, publish_scope, rollback_scope


def drill():
    with connect("owner") as db, connect("reader") as reader:
        if db.info.host != "warehouse" or db.execute("SHOW cluster_name").fetchone()[0] != "quant-p4":
            raise RuntimeError("Requires the isolated P4 warehouse")
        assert reader.execute("SELECT has_schema_privilege('state','USAGE')").fetchone() == (False,)

        def current():
            return reader.execute("SELECT release_id,as_of_utc FROM serving.serving_releases "
                                  "WHERE scope='daily' AND is_current").fetchone()

        active = current()
        if active is None:
            raise RuntimeError("Bootstrap initial daily Serving release before running recovery drill")
        previous, stamp = active
        rid = "p4-" + uuid4().hex

        def publish(**kwargs):
            return publish_scope(db, "/data/duckdb/crypto_quant_gold.duckdb", "daily", release_id=rid,
                                 as_of_utc=stamp, include_ops=False, **kwargs)

        with connect("owner") as other:
            other.execute("SELECT pg_advisory_lock(hashtextextended(%s,0))", (ADVISORY_LOCK_KEY,))
            try:
                publish()
            except RuntimeError as error:
                assert "owns the advisory lock" in str(error)
            else:
                raise AssertionError("Second writer entered")
        try:
            publish(fail_after_table="fact_price_daily")
        except RuntimeError as error:
            assert "Injected mid-publish failure" in str(error)
        else:
            raise AssertionError("Expected an interrupted publication")
        assert current() == (previous, stamp)
        assert reader.execute("SELECT status FROM serving.serving_releases WHERE release_id=%s",
                              (rid,)).fetchone() == ("FAILED",)
        publish()
        assert current() == (rid, stamp)
        try:
            replay = publish()
            assert replay["status"] == "already_published"
            n, keys = reader.execute("SELECT count(*),count(distinct (symbol,bar_date)) "
                                     "FROM serving.fact_price_daily").fetchone()
            assert n == keys and n > 0
        finally:
            rollback_scope(db, "daily", target_release_id=previous, reason="P4 recovery drill")
        assert current() == (previous, stamp)
        print("PASS writer exclusion, staged failure, retry, replay, rollback", n, "daily keys")


if __name__ == "__main__":
    drill()
