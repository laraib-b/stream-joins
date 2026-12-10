from stream_joins import JoinConfig, ListRelation, MeshJoin


def test_meshjoin_enriches_matching_keys():
    relation = ListRelation(
        rows=[
            {"product_id": "P1", "category": "Toys"},
            {"product_id": "P2", "category": "Books"},
            {"product_id": "P3", "category": "Music"},
        ],
        page_size=2,
        join_key="product_id",
    )
    stream = [
        {"transaction_id": "T1", "product_id": "P1", "qty": 1},
        {"transaction_id": "T2", "product_id": "P2", "qty": 2},
        {"transaction_id": "T3", "product_id": "P1", "qty": 3},
    ]
    join = MeshJoin(relation, JoinConfig(w=2, b=1, l=1, page_size=2))
    out = join.join_all(stream)

    assert len(out) == 3
    by_txn = {r["transaction_id"]: r for r in out}
    assert by_txn["T1"]["category"] == "Toys"
    assert by_txn["T2"]["category"] == "Books"
    assert by_txn["T3"]["category"] == "Toys"
    assert join.metrics.stream_ingested == 3
    assert join.metrics.matches_emitted == 3


def test_meshjoin_ignores_non_matching_keys():
    relation = ListRelation(
        rows=[{"product_id": "P9", "category": "Other"}],
        page_size=1,
        join_key="product_id",
    )
    stream = [{"transaction_id": "T1", "product_id": "P1", "qty": 1}]
    join = MeshJoin(relation, JoinConfig(w=1, b=1, l=1, page_size=1))
    out = join.join_all(stream)
    assert out == []
    assert join.metrics.stream_ingested == 1
