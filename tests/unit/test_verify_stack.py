import pytest

from infra.aws import verify_stack


def test_stack_checks_scheduled_heartbeat_and_targets(monkeypatch):
    data = {
        8080: {k: {"status": "healthy"} for k in ("metadatabase", "dag_processor")},
        3012: {"database": "ok"},
        "targets": {
            "data": {
                "activeTargets": [
                    {"labels": {"job": job}, "health": "up"} for job in ("quant", "web")
                ]
            }
        },
        "rules": {
            "data": {
                "groups": [
                    {
                        "rules": [
                            {"health": "ok", "state": "inactive"} for _ in range(10)
                        ]
                    }
                ]
            }
        },
    }
    monkeypatch.setattr(
        verify_stack,
        "read",
        lambda port, path: data[path.split("/")[-1] if port == 9090 else port],
    )
    verify_stack.verify(False)
    data[8080]["scheduler"] = {"status": "unhealthy"}
    with pytest.raises(ValueError, match="scheduler"):
        verify_stack.verify(True)
    data[8080]["scheduler"]["status"] = "healthy"
    verify_stack.verify(True)
    data["targets"]["data"]["activeTargets"][0]["health"] = "down"
    with pytest.raises(ValueError, match="scrape"):
        verify_stack.verify(True)


def test_slot_comparison_only_counts_revised_overlap():
    from scripts.serving_coverage import compare

    def snapshot(values):
        return {"series": {"price": {"symbols": {"BTC": {"fingerprints": values}}}}}

    old = snapshot({"01": "a", "02": "b", "03": "c"})
    new = snapshot({"02": "b", "03": "d", "04": "e"})
    assert list(compare(old, new)) == [
        {"dataset": "price", "symbol": "BTC", "compared": 2, "changed": ["03"]}
    ]
