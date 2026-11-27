import pytest

from pipeline.dag import DAG, CycleError
from pipeline.quality import DataQualityError


def test_topological_order_respects_deps():
    dag = DAG("t")
    dag.add("c", lambda: None, deps=["a", "b"]).add("a", lambda: None).add("b", lambda: None, deps=["a"])
    order = dag.order()
    assert order.index("a") < order.index("b") < order.index("c")


def test_cycle_detected():
    dag = DAG("t").add("a", lambda: None, deps=["b"]).add("b", lambda: None, deps=["a"])
    with pytest.raises(CycleError):
        dag.order()


def test_unknown_dependency():
    with pytest.raises(KeyError):
        DAG("t").add("a", lambda: None, deps=["nope"]).order()


def test_retries_then_success():
    calls = {"n": 0}

    def flaky():
        calls["n"] += 1
        if calls["n"] < 3:
            raise IOError("transient")

    status = DAG("t", max_retries=2).add("flaky", flaky).run()
    assert status == {"flaky": "success"}
    assert calls["n"] == 3


def test_failure_marks_downstream_upstream_failed():
    log = []
    dag = DAG("t", max_retries=1, on_task_end=lambda *a: log.append((a[1], a[2], a[3])))
    dag.add("boom", lambda: 1 / 0).add("after", lambda: None, deps=["boom"])
    status = dag.run()
    assert status == {"boom": "failed", "after": "upstream_failed"}
    assert ("boom", "failed", 2) in log


def test_dq_errors_are_not_retried():
    calls = {"n": 0}

    def bad_data():
        calls["n"] += 1
        raise DataQualityError("silver.orders.unique(order_id)")

    DAG("t", max_retries=5).add("dq", bad_data).run()
    assert calls["n"] == 1
