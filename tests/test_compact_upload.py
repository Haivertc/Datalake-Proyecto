import io
from datetime import date

import pyarrow.parquet as pq

import collector
import compact
import upload
from conftest import dlk, write_raw


def build(tmp_path, chunk=4):
    lines = []
    for day in (16, 17):
        for i in range(10):
            # ts desordenados a propósito
            lines.append(dlk(ts=f"2026-11-{day}T{(9 - i):02d}:00:00.000Z", trace_id=f"d{day}-{i}"))
    write_raw(tmp_path, "gateway-gw1-20261116-13.jsonl", lines)
    collector.Collector(tmp_path, chunk_rows=chunk).run()


def snapshot(root):
    return sorted((p.relative_to(root).as_posix(), p.stat().st_size)
                  for p in (root / "lake").rglob("*.parquet"))


def test_compaction_merges_sorts_and_is_idempotent(tmp_path):
    build(tmp_path)
    p16 = tmp_path / "lake/year=2026/month=11/day=16/service=gateway"
    p17 = tmp_path / "lake/year=2026/month=11/day=17/service=gateway"
    assert len(list(p16.glob("*.parquet"))) == 3
    s1 = compact.compact(tmp_path, today=date(2026, 11, 17), out=io.StringIO())
    assert s1["particiones_compactadas"] == 1
    files16 = list(p16.glob("*.parquet"))
    assert len(files16) == 1 and files16[0].name.startswith("part-compact-")
    assert len(list(p17.glob("*.parquet"))) == 3          # el día "de hoy" no se toca
    t = pq.read_table(files16[0])
    assert t.num_rows == 10
    ts = t.column("ts").to_pylist()
    assert ts == sorted(ts)

    before = snapshot(tmp_path)
    s2 = compact.compact(tmp_path, today=date(2026, 11, 17), out=io.StringIO())
    assert s2["particiones_compactadas"] == 0
    assert snapshot(tmp_path) == before                     # segunda corrida: nada cambia


def test_late_data_is_merged_into_existing_compact(tmp_path):
    build(tmp_path)
    compact.compact(tmp_path, today=date(2026, 11, 18), out=io.StringIO())
    write_raw(tmp_path, "gateway-gw1-20261116-23.jsonl", [dlk(ts="2026-11-16T23:59:59.000Z", trace_id="late")])
    collector.Collector(tmp_path).run()
    compact.compact(tmp_path, today=date(2026, 11, 18), out=io.StringIO())
    files = list((tmp_path / "lake/year=2026/month=11/day=16/service=gateway").glob("*.parquet"))
    assert len(files) == 1 and pq.read_table(files[0]).num_rows == 11


def test_upload_dry_run_never_includes_raw_quarantine_or_processed(tmp_path, monkeypatch):
    for var in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN", "AWS_REGION"):
        monkeypatch.delenv(var, raising=False)
    build(tmp_path)
    # Basura que nunca debe subirse
    write_raw(tmp_path, "gateway-gw1-20261118-10.jsonl", [dlk()])
    for d in ("quarantine", "processed"):
        (tmp_path / d).mkdir(exist_ok=True)
        (tmp_path / d / "x.parquet").write_text("x")
    (tmp_path / "raw" / "y.parquet").write_text("x")

    out = io.StringIO()
    stats = upload.run(tmp_path, "bucket", prefix="dlk", dry_run=True, out=out)
    text = out.getvalue()
    assert stats["subidos"] == len(list((tmp_path / "lake").rglob("*.parquet"))) > 0
    for forbidden in ("raw", "quarantine", "processed"):
        assert f"/{forbidden}/" not in text
    files, _ = upload.plan(tmp_path, "dlk")
    assert all(key.startswith("dlk/year=") for _, key in files)
    assert all("lake" in path.parts for path, _ in files)


class FakeS3:
    def __init__(self, objects):
        self.objects = dict(objects)
        self.uploaded, self.deleted = [], []

    def get_paginator(self, _name):
        fake = self

        class P:
            def paginate(self, Bucket, Prefix):
                yield {"Contents": [{"Key": k, "Size": s} for k, s in fake.objects.items()
                                    if k.startswith(Prefix)]}
        return P()

    def upload_file(self, path, bucket, key):
        self.uploaded.append(key)

    def delete_objects(self, Bucket, Delete):
        self.deleted += [o["Key"] for o in Delete["Objects"]]


def test_prune_deletes_only_stale_objects_of_local_partitions(tmp_path):
    build(tmp_path)
    compact.compact(tmp_path, today=date(2026, 11, 18), out=io.StringIO())
    files, _ = upload.plan(tmp_path)
    already = {files[0][1]: files[0][0].stat().st_size}
    stale = "year=2026/month=11/day=16/service=gateway/part-viejo.parquet"
    other = "year=2026/month=10/day=01/service=gateway/part-otro.parquet"   # partición no local
    s3 = FakeS3({**already, stale: 10, other: 10})
    stats = upload.run(tmp_path, "b", prune=True, client=s3, out=io.StringIO())
    assert stats["sin_cambios"] == 1
    assert len(s3.uploaded) == len(files) - 1
    assert s3.deleted == [stale]
