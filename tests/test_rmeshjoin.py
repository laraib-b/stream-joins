import pytest

from stream_joins import JoinConfig, ListRelation, RMeshJoin, build_join
from stream_joins.cachejoin import CacheJoin
from stream_joins.hybridjoin import HybridJoin


def _relation():
    return ListRelation(
        rows=[
            {"customer_id": "C1", "gender": "F"},
            {"customer_id": "C2", "gender": "M"},
            {"customer_id": "C3", "gender": "F"},
            {"customer_id": "C4", "gender": "M"},
        ],
        page_size=1,
        join_key="customer_id",
    )


def test_rmeshjoin_with_logical_partitions():
    stream = [
        {"transaction_id": "T1", "customer_id": "C1"},
        {"transaction_id": "T2", "customer_id": "C3"},
    ]
    # b=2 pages physically, l=2 logical partitions => b_P=1
    join = RMeshJoin(_relation(), JoinConfig(w=1, b=2, l=2, page_size=1))
    out = join.join_all(stream)
    assert {r["transaction_id"] for r in out} == {"T1", "T2"}
    genders = {r["transaction_id"]: r["gender"] for r in out}
    assert genders["T1"] == "F"
    assert genders["T2"] == "F"
    assert join.metrics.logical_probes >= 2


def test_rmeshjoin_l1_matches_expected_enrichment():
    stream = [{"transaction_id": "T9", "customer_id": "C2", "qty": 5}]
    join = RMeshJoin(_relation(), JoinConfig(w=1, b=1, l=1, page_size=1))
    out = join.join_all(stream)
    assert len(out) == 1
    assert out[0]["gender"] == "M"
    assert out[0]["qty"] == 5


def test_config_requires_b_divisible_by_l():
    with pytest.raises(ValueError):
        JoinConfig(w=10, b=5, l=2, page_size=10)


def test_build_join_factory_and_stubs():
    rel = _relation()
    assert build_join("r-meshjoin", rel).name == "r-meshjoin"
    assert build_join("meshjoin", rel).name == "meshjoin"
    with pytest.raises(NotImplementedError):
        list(CacheJoin(rel).join_stream([{"customer_id": "C1"}]))
    with pytest.raises(NotImplementedError):
        list(HybridJoin(rel).join_stream([{"customer_id": "C1"}]))
