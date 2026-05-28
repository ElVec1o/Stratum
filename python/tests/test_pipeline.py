"""Python-side smoke tests against libstratum."""
import time
import numpy as np
import pytest

from stratum import Pipeline, PipelineConfig, version


def test_version_string():
    assert version() == "0.7.0"


def test_topk_python_bulk():
    from stratum import TopK
    rng = np.random.default_rng(0)
    data = rng.integers(0, 2**63 - 1, size=100_000, dtype=np.uint64)
    tk = TopK(k=50, backend="python")
    tk.add_many(data)
    top = tk.top()
    # The Top-50 must equal np.partition's selection.
    ref = np.partition(data, -50)[-50:]
    assert set(top) == set(int(x) for x in ref)


def test_topk_python_streaming():
    from stratum import TopK
    rng = np.random.default_rng(0)
    data = rng.integers(0, 2**63 - 1, size=10_000, dtype=np.uint64)
    tk = TopK(k=20, backend="python")
    for v in data.tolist():
        tk.add(v)
    top = tk.top()
    ref = sorted(set(data.tolist()), reverse=True)[:20]
    # Approximate: streaming preserves duplicates differently. But for
    # high-entropy random uint64 there are no duplicates, so MUST match.
    assert top == ref


def test_topk_native_bulk_matches_python():
    from stratum import TopK
    rng = np.random.default_rng(1)
    data = rng.integers(0, 2**63 - 1, size=200_000, dtype=np.uint64)
    py = TopK(k=64, backend="python");      py.add_many(data)
    with TopK(k=64, backend="native", shards=2) as nv:
        nv.add_many(data)
        nv_top = nv.top()
    assert set(py.top()) == set(nv_top)


def test_streamfilter_python():
    from stratum import StreamFilter
    f = StreamFilter(expected_keys=1000, backend="python")
    keys = np.arange(1, 1001, dtype=np.uint64)
    f.add_many(keys)
    for k in keys:
        assert f.contains(int(k))


def test_filter_membership():
    from stratum import Filter
    keys = np.arange(1, 2001, dtype=np.uint64)
    with Filter(expected_keys=len(keys), shards=1) as f:
        assert f.build_shard(0, keys) == 0
        for k in keys:
            assert f.contains(0, int(k)), f"missing {k}"


def test_filter_save_load(tmp_path):
    from stratum import Filter
    keys = (np.arange(1, 1001, dtype=np.uint64) * 0x9E3779B97F4A7C15) & ((1 << 63) - 1)
    path = str(tmp_path / "f.sst")
    with Filter(expected_keys=len(keys), shards=1) as f:
        assert f.build_shard(0, keys) == 0
        f.save(path)
    g = Filter.load(path)
    try:
        for k in keys:
            assert g.contains(0, int(k))
    finally:
        g.close()


def test_pipeline_roundtrip():
    cfg = PipelineConfig(shards=2, queue_size=4096, local_k=16, global_k=16,
                         topk_buffer=128, merge_interval_ms=15)
    with Pipeline(cfg) as p:
        assert p.shards == 2
        data = np.arange(1, 50_000, dtype=np.uint64)
        accepted = p.ingest_bulk(data, shard_hint=-1)
        assert accepted > 0
        # Wait for a merge cycle.
        g0 = p.merge_generation()
        deadline = time.perf_counter() + 1.0
        while p.merge_generation() == g0 and time.perf_counter() < deadline:
            time.sleep(0.01)
        top = p.global_topk()
        assert len(top) > 0
        # Descending.
        assert all(top[i] >= top[i+1] for i in range(len(top) - 1))


def test_bulk_targeted_shard():
    cfg = PipelineConfig(shards=2, queue_size=2048, local_k=8, global_k=8,
                         topk_buffer=64, merge_interval_ms=10)
    with Pipeline(cfg) as p:
        vals = list(range(1000))
        accepted = p.ingest_bulk(vals, shard_hint=0)
        assert accepted == 1000
