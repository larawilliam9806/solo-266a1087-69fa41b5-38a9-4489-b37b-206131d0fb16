"""重号查询、归并、失败回滚、归并与检修并发。"""
import threading
import uuid

import pytest
from sqlalchemy import event, select

from app.database import engine
from app.exceptions import DeviceRemovedError
from app.models import Device, Maintenance
from app.serials import normalize_serial


def test_find_duplicate_groups(client, db):
    from tests.conftest import make_device, make_maintenance

    d1 = make_device(db, "Abc123")
    d2 = make_device(db, "abc123")
    make_device(db, "Unique01")
    make_maintenance(db, d1.id, "m1")
    make_maintenance(db, d2.id, "m2")
    db.commit()

    groups = client.get("/api/v1/duplicates").json()
    assert len(groups) == 1
    group = groups[0]
    assert group["serial_norm"] == "ABC123"
    assert group["variants"] == ["Abc123", "abc123"]
    assert group["device_count"] == 2
    assert group["maintenance_count"] == 2


def test_merge_moves_maintenances_and_removes_others(client, db):
    from tests.conftest import make_device, make_maintenance

    d1 = make_device(db, "A1B2C3")
    d2 = make_device(db, "a1b2c3")
    d3 = make_device(db, "A1b2c3")
    make_maintenance(db, d1.id, "d1-m")
    make_maintenance(db, d2.id, "d2-m")
    make_maintenance(db, d3.id, "d3-m")
    db.commit()

    r = client.post(
        "/api/v1/merge",
        json={"serial": "a1b2c3", "keep_device_id": str(d2.id)},
    )
    assert r.status_code == 200, r.text
    result = r.json()
    assert result["kept_device_id"] == str(d2.id)
    assert set(result["removed_device_ids"]) == {str(d1.id), str(d3.id)}
    assert result["migrated_maintenance_count"] == 2

    # 检修全部可从保留 ID 查到
    detail = client.get(f"/api/v1/devices/{d2.id}").json()
    assert {m["description"] for m in detail["maintenances"]} == {
        "d1-m",
        "d2-m",
        "d3-m",
    }

    # 被移除设备的状态与指针
    db.expire_all()
    removed = db.get(Device, d1.id)
    assert removed.status == "removed"
    assert removed.merged_into_id == d2.id

    # 重号已清
    assert client.get("/api/v1/duplicates").json() == []

    # 向已移除 ID 登记检修报错
    r2 = client.post(
        f"/api/v1/devices/{d1.id}/maintenances",
        json={"description": "x"},
    )
    assert r2.status_code == 410
    assert r2.json()["merged_into_id"] == str(d2.id)


def test_merge_rolls_back_when_failed(db, monkeypatch):
    """模拟归并过程中失败：整组保持原状。"""
    from tests.conftest import make_device, make_maintenance
    from app.services import merge_devices

    d1 = make_device(db, "Roll01")
    d2 = make_device(db, "roll01")
    make_maintenance(db, d1.id, "m1")
    make_maintenance(db, d2.id, "m2")
    db.commit()

    def boom(self, *args, **kwargs):
        raise RuntimeError("simulated failure during merge")

    monkeypatch.setattr("sqlalchemy.orm.Session.flush", boom)

    with pytest.raises(RuntimeError):
        merge_devices(db, "roll01", d1.id)
    monkeypatch.undo()

    # 整组保持原状：两台设备仍在役，检修仍挂原设备
    db.expire_all()
    devices = list(
        db.scalars(
            select(Device).where(
                Device.serial_norm == normalize_serial("roll01")
            )
        )
    )
    assert {d.status for d in devices} == {"active"}
    assert len(devices) == 2
    maintenance_rows = db.execute(
        select(Maintenance.device_id, Maintenance.description)
    ).all()
    by_device: dict[uuid.UUID, list[str]] = {}
    for device_id, description in maintenance_rows:
        by_device.setdefault(device_id, []).append(description)
    assert by_device[d1.id] == ["m1"]
    assert by_device[d2.id] == ["m2"]

    # 回滚后服务恢复正常，归并可成功
    result = merge_devices(db, "roll01", d1.id)
    assert result["kept_device_id"] == d1.id


def test_merge_rejects_unknown_keep_id(client, db):
    from tests.conftest import make_device

    d1 = make_device(db, "Xy01")
    make_device(db, "xy01")
    db.commit()

    r = client.post(
        "/api/v1/merge",
        json={"serial": "xy01", "keep_device_id": str(uuid.uuid4())},
    )
    assert r.status_code == 404
    assert r.json()["code"] == "no_duplicates"

    r2 = client.post(
        "/api/v1/merge",
        json={"serial": "nope99", "keep_device_id": str(d1.id)},
    )
    assert r2.status_code == 404


def test_concurrent_merge_and_maintenance(client, db):
    """归并与检修并发：检修若成功，之后一定能从保留 ID 查到，且计入迁移条数。"""
    from tests.conftest import make_device, make_maintenance
    from app.database import SessionLocal

    d1 = make_device(db, "Con01")
    d2 = make_device(db, "con01")
    make_maintenance(db, d1.id, "old-1")
    make_maintenance(db, d2.id, "old-2")
    db.commit()

    ids = {"d1": d1.id, "d2": d2.id}
    outcomes: dict[str, object] = {}
    ready = threading.Barrier(2)

    def do_merge():
        ready.wait()
        with SessionLocal() as session:
            from app.services import merge_devices
            try:
                outcomes["merge"] = merge_devices(session, "con01", ids["d1"])
            except Exception as exc:  # 归并失败也记录，断言阶段排查
                outcomes["merge"] = exc

    def do_maintenance():
        ready.wait()
        with SessionLocal() as session:
            from app.services import add_maintenance
            try:
                add_maintenance(
                    session, ids["d2"], "concurrent-maintenance"
                )
                outcomes["maint"] = "ok"
            except DeviceRemovedError:
                outcomes["maint"] = "removed"
            except Exception as exc:
                outcomes["maint"] = exc

    t1 = threading.Thread(target=do_merge)
    t2 = threading.Thread(target=do_maintenance)
    t1.start()
    t2.start()
    t1.join()
    t2.join()

    # 归并本身必须成功
    assert not isinstance(outcomes["merge"], Exception), outcomes
    merge_result = outcomes["merge"]

    # 归并完成：保留 d1
    db.expire_all()
    kept = db.get(Device, ids["d1"])
    removed = db.get(Device, ids["d2"])
    assert kept.status == "active"
    assert removed.status == "removed"
    assert removed.merged_into_id == kept.id

    # 保留 ID 详情可见全组检修，记录中的设备 ID 显示为保留 ID
    detail = client.get(f"/api/v1/devices/{kept.id}").json()
    descriptions = {m["description"] for m in detail["maintenances"]}
    assert {"old-1", "old-2"} <= descriptions
    assert all(m["device_id"] == str(kept.id) for m in detail["maintenances"])

    # 被移除 ID 查不到这些检修
    removed_detail = client.get(f"/api/v1/devices/{removed.id}").json()
    assert removed_detail["status"] == "removed"
    assert removed_detail["maintenances"] == []

    # 咨询锁决定两种合法时序之一：
    #   A. 检修先拿锁并提交 -> 归并把它计入迁移条数，之后可从保留 ID 查到；
    #   B. 归并先拿锁并提交 -> 检修排队后发现设备已移除，报 410。
    if outcomes["maint"] == "removed":
        assert "concurrent-maintenance" not in descriptions
        assert merge_result["migrated_maintenance_count"] == 1
    else:
        assert outcomes["maint"] == "ok", outcomes
        assert "concurrent-maintenance" in descriptions
        assert merge_result["migrated_maintenance_count"] == 2


def test_merge_does_not_scan_or_rewrite_maintenances(client, db):
    """归并请求不得扫描或改写检修表：全程不应出现针对 maintenances 的 SQL。"""
    from tests.conftest import make_device, make_maintenance

    d1 = make_device(db, "NoScan1")
    d2 = make_device(db, "noscan1")
    make_maintenance(db, d1.id, "m1")
    make_maintenance(db, d2.id, "m2")
    db.commit()

    statements: list[str] = []

    def listener(conn, cursor, statement, parameters, context, executemany):
        statements.append(statement)

    event.listen(engine, "before_cursor_execute", listener)
    try:
        r = client.post(
            "/api/v1/merge",
            json={"serial": "noscan1", "keep_device_id": str(d1.id)},
        )
        assert r.status_code == 200, r.text
    finally:
        event.remove(engine, "before_cursor_execute", listener)

    touched = [s for s in statements if "maintenances" in s.lower()]
    assert touched == [], f"归并不应触碰检修表：{touched}"
    # 条数仍然准确
    assert r.json()["migrated_maintenance_count"] == 1


def test_merge_counts_maintenance_written_before_merge(client, db):
    """归并提交前已成功写入被移除设备的补录，必须计入迁移条数。"""
    from tests.conftest import make_device, make_maintenance

    d1 = make_device(db, "Cnt01")
    d2 = make_device(db, "cnt01")
    make_maintenance(db, d1.id, "keep-own")
    make_maintenance(db, d2.id, "removed-old")
    db.commit()

    # 归并前，向将被移除的设备成功补录一条
    r = client.post(
        f"/api/v1/devices/{d2.id}/maintenances",
        json={"description": "last-minute"},
    )
    assert r.status_code == 201, r.text

    r = client.post(
        "/api/v1/merge",
        json={"serial": "cnt01", "keep_device_id": str(d1.id)},
    )
    assert r.status_code == 200, r.text
    # removed-old 与 last-minute 都计入
    assert r.json()["migrated_maintenance_count"] == 2

    detail = client.get(f"/api/v1/devices/{d1.id}").json()
    assert {m["description"] for m in detail["maintenances"]} == {
        "keep-own",
        "removed-old",
        "last-minute",
    }


def test_removed_id_hides_maintenances_and_kept_id_shows_all(client, db):
    """归并提交后：保留 ID 查到全组检修（检修 ID 照旧、设备 ID 显示保留 ID），
    被移除 ID 查不到这些检修，再补录仍报 410。"""
    from tests.conftest import make_device, make_maintenance

    d1 = make_device(db, "Vis01")
    d2 = make_device(db, "vis01")
    m1 = make_maintenance(db, d1.id, "m1")
    m2 = make_maintenance(db, d2.id, "m2")
    db.commit()
    maintenance_ids_before = {str(m1.id), str(m2.id)}

    r = client.post(
        "/api/v1/merge",
        json={"serial": "vis01", "keep_device_id": str(d1.id)},
    )
    assert r.status_code == 200, r.text

    # 保留 ID：全组检修可见，检修 ID 不变，设备 ID 显示为保留 ID
    kept = client.get(f"/api/v1/devices/{d1.id}").json()
    assert kept["status"] == "active"
    assert {m["id"] for m in kept["maintenances"]} == maintenance_ids_before
    assert all(m["device_id"] == str(d1.id) for m in kept["maintenances"])

    # 被移除 ID：查不到这些检修
    removed = client.get(f"/api/v1/devices/{d2.id}").json()
    assert removed["status"] == "removed"
    assert removed["merged_into_id"] == str(d1.id)
    assert removed["maintenances"] == []

    # 再补录仍报 410
    r2 = client.post(
        f"/api/v1/devices/{d2.id}/maintenances",
        json={"description": "x"},
    )
    assert r2.status_code == 410
    assert r2.json()["code"] == "device_removed"
    assert r2.json()["merged_into_id"] == str(d1.id)


def test_detail_consistent_snapshot_while_merge(client, db):
    """查询与归并同时进行：设备状态与检修清单必须反映同一时点。

    对被移除设备的任何一次观察只能是：
      - 归并前：status=active，清单恰为自己的记录（设备 ID 是自己）；
      - 归并后：status=removed，清单为空，merged_into_id 指向保留 ID。
    对保留设备的任何一次观察：status=active，自己的记录始终在，
    且所有记录的设备 ID 都显示为保留 ID。
    """
    from tests.conftest import make_device, make_maintenance

    d1 = make_device(db, "Snap01")
    d2 = make_device(db, "snap01")
    make_maintenance(db, d1.id, "k1")
    make_maintenance(db, d2.id, "r1")
    db.commit()

    bad: list[dict] = []
    ready = threading.Barrier(3)

    def check_d2(detail: dict):
        if detail["status"] == "active":
            rows = detail["maintenances"]
            if [m["description"] for m in rows] != ["r1"]:
                bad.append(detail)
            elif rows[0]["device_id"] != str(d2.id):
                bad.append(detail)
        elif detail["status"] == "removed":
            if detail["maintenances"] != []:
                bad.append(detail)
            elif detail["merged_into_id"] != str(d1.id):
                bad.append(detail)
        else:
            bad.append(detail)

    def check_d1(detail: dict):
        rows = detail["maintenances"]
        if detail["status"] != "active":
            bad.append(detail)
        elif "k1" not in {m["description"] for m in rows}:
            bad.append(detail)
        elif not all(m["device_id"] == str(d1.id) for m in rows):
            bad.append(detail)

    def reader(device_id, check):
        ready.wait()
        for _ in range(50):
            check(client.get(f"/api/v1/devices/{device_id}").json())

    def merger():
        ready.wait()
        r = client.post(
            "/api/v1/merge",
            json={"serial": "snap01", "keep_device_id": str(d1.id)},
        )
        assert r.status_code == 200, r.text

    threads = [
        threading.Thread(target=reader, args=(d2.id, check_d2)),
        threading.Thread(target=reader, args=(d1.id, check_d1)),
        threading.Thread(target=merger),
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert bad == [], f"观察到状态与清单不一致的快照：{bad[:3]}"
