"""核心业务逻辑：登记、检修、查重、归并、数据库唯一约束管理。"""
import uuid

from psycopg.errors import UniqueViolation
from sqlalchemy import func, or_, select, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.config import UNIQUE_INDEX_NAME
from app.exceptions import (
    DeviceNotFoundError,
    DeviceRemovedError,
    DuplicatesRemainingError,
    InvalidSerialError,
    NoDuplicatesError,
    SerialConflictError,
    UniqueIndexBuildError,
)
from app.models import (
    STATUS_ACTIVE,
    STATUS_REMOVED,
    Device,
    Maintenance,
)
from app.schemas import DeviceDetail, MaintenanceOut
from app.serials import normalize_serial, serial_xact_lock, validate_serial


def get_device_or_404(session: Session, device_id: uuid.UUID) -> Device:
    device = session.get(Device, device_id)
    if device is None:
        raise DeviceNotFoundError(f"设备 {device_id} 不存在")
    return device


# ---------------------------------------------------------------------------
# 设备登记
# ---------------------------------------------------------------------------
def register_device(session: Session, raw_serial: str) -> Device:
    """登记新设备。

    - 序列号限英文字母和数字；
    - 忽略大小写查重，已有号（含同组其他大小写变体）拒绝登记；
    - 同一新号并发登记时，靠序列号咨询锁串行化，最多成功一笔。
    """
    try:
        validate_serial(raw_serial)
    except ValueError as exc:
        raise InvalidSerialError(str(exc)) from exc

    norm = normalize_serial(raw_serial)
    with serial_xact_lock(session, norm):
        existing = session.scalar(
            select(Device).where(
                Device.serial_norm == norm,
                Device.status == STATUS_ACTIVE,
            )
        )
        if existing is not None:
            raise SerialConflictError(
                f"序列号已存在（忽略大小写）：已登记为 {existing.serial}",
                existing_device_id=existing.id,
            )
        device = Device(
            serial=raw_serial,
            serial_norm=norm,
            status=STATUS_ACTIVE,
        )
        session.add(device)
        try:
            session.flush()
        except IntegrityError as exc:
            # 数据库唯一约束已启用时的兜底拦截
            if isinstance(exc.orig, UniqueViolation):
                session.rollback()
                raise SerialConflictError(
                    "序列号已存在（数据库唯一约束拦截）",
                    existing_device_id=None,
                ) from exc
            raise
        session.commit()
        session.refresh(device)
        return device


# ---------------------------------------------------------------------------
# 检修登记与查询
# ---------------------------------------------------------------------------
def add_maintenance(
    session: Session, device_id: uuid.UUID, description: str
) -> Maintenance:
    """向设备登记一条检修记录；已移除设备拒绝登记，事务在调用方回滚。"""
    get_device_or_404(session, device_id)

    # 与归并操作互斥：先拿同序列号咨询锁（与归并相同的加锁顺序），
    # 保证与归并并发的检修要么先于归并提交、要么排队后拿到最终归属。
    # 设备的 serial_norm 不会变更，可先按 ID 取序列号再加锁。
    serial_norm = session.scalar(
        select(Device.serial_norm).where(Device.id == device_id)
    )
    if serial_norm is None:
        raise DeviceNotFoundError(f"设备 {device_id} 不存在")

    with serial_xact_lock(session, serial_norm):
        # 加锁后重新读取状态：等待期间设备可能已被归并移除
        device = session.get(Device, device_id)
        if device is None:
            raise DeviceNotFoundError(f"设备 {device_id} 不存在")
        if device.status == STATUS_REMOVED:
            raise DeviceRemovedError(
                f"设备 {device_id} 已被归并移除，不能再登记检修",
                merged_into_id=device.merged_into_id,
            )
        record = Maintenance(device_id=device.id, description=description)
        session.add(record)
        # 同事务维护每设备检修计数：归并凭它给出迁移条数，无需扫描检修表
        device.maintenance_count += 1
        session.flush()
        session.commit()
        session.refresh(record)
        return record


def list_devices(session: Session, *, include_removed: bool = False):
    stmt = select(Device)
    if not include_removed:
        stmt = stmt.where(Device.status == STATUS_ACTIVE)
    return list(session.scalars(stmt.order_by(Device.created_at, Device.id)))


def get_device_detail(session: Session, device_id: uuid.UUID) -> DeviceDetail:
    """设备详情：设备状态与检修清单取自同一事务快照（REPEATABLE READ）。

    归并只改设备行的别名指针，检修行保持原样，因此这里按别名归组：

    - 在役（含被保留）设备：清单 = 自己 + 所有并入它的设备的检修，
      记录中的设备 ID 一律显示为本设备（保留）ID，检修 ID 不变；
    - 已移除设备：返回空清单——这些检修只能通过保留 ID 查到。

    整个读取在 REPEATABLE READ 快照内完成：与归并并发时，
    状态与清单要么同时是归并前、要么同时是归并后，不会混杂。
    """
    # 结束可能残留的空闲事务，确保隔离级别在事务开始前设置生效
    session.rollback()
    session.connection(execution_options={"isolation_level": "REPEATABLE READ"})
    try:
        device = session.get(Device, device_id)
        if device is None:
            raise DeviceNotFoundError(f"设备 {device_id} 不存在")

        maintenances: list[MaintenanceOut] = []
        if device.status != STATUS_REMOVED:
            # 同组成员：自己 + merged_into_id 指向自己的被移除设备
            group_ids = list(
                session.scalars(
                    select(Device.id).where(
                        or_(
                            Device.id == device.id,
                            Device.merged_into_id == device.id,
                        )
                    )
                )
            )
            rows = session.scalars(
                select(Maintenance)
                .where(Maintenance.device_id.in_(group_ids))
                .order_by(Maintenance.created_at, Maintenance.id)
            ).all()
            maintenances = [
                MaintenanceOut(
                    id=row.id,
                    # 记录中的设备 ID 显示为保留 ID（物理行不改写）
                    device_id=device.id,
                    description=row.description,
                    created_at=row.created_at,
                )
                for row in rows
            ]

        detail = DeviceDetail(
            id=device.id,
            serial=device.serial,
            serial_norm=device.serial_norm,
            status=device.status,
            merged_into_id=device.merged_into_id,
            created_at=device.created_at,
            maintenances=maintenances,
        )
        session.commit()
        return detail
    except Exception:
        session.rollback()
        raise


# ---------------------------------------------------------------------------
# 重号查询与归并
# ---------------------------------------------------------------------------
def find_duplicate_groups(session: Session):
    """返回仍存在重号（忽略大小写）的在役设备分组。"""
    dup_norms = select(Device.serial_norm).where(
        Device.status == STATUS_ACTIVE
    ).group_by(Device.serial_norm).having(func.count(Device.id) > 1)

    norms = list(session.scalars(dup_norms))
    groups = []
    for norm in norms:
        devices = list(
            session.scalars(
                select(Device)
                .where(
                    Device.serial_norm == norm,
                    Device.status == STATUS_ACTIVE,
                )
                .order_by(Device.created_at, Device.id)
            )
        )
        groups.append(
            {
                "serial_norm": norm,
                "variants": sorted({d.serial for d in devices}),
                "device_count": len(devices),
                # 直接汇总每设备计数，不扫描检修表
                "maintenance_count": sum(d.maintenance_count for d in devices),
                "devices": devices,
            }
        )
    return groups


def merge_devices(
    session: Session, raw_serial: str, keep_device_id: uuid.UUID
) -> dict:
    """归并同一序列号（忽略大小写）下的重号设备。

    优化后的归并**不扫描、不改写检修表**，与组内检修记录数量无关：

    1. 检修行保持原 `device_id` 不动，被移除设备行上的
       `merged_into_id` 作为别名指针，查询时按别名归组；
    2. 迁移条数直接读取各被移除设备的 `maintenance_count`
       （由检修登记在同一事务内维护，启动迁移已回填历史数据）。

    计数在序列号咨询锁内读取：与归并并发的补录若已先于归并提交，
    其计数已包含在内；未提交的补录排队拿到锁后会看到设备已移除，
    按 410 拒绝，不会漏计也不会多计。

    步骤在单个事务内完成，任一步失败整组回滚、保持原状：
      1. 锁住该序列号；
      2. 找到同组在役设备，校验保留 ID 属于该组且组内至少两条；
      3. 其余设备标记为 removed 并指向保留 ID；
      4. 提交。
    """
    try:
        validate_serial(raw_serial)
    except ValueError as exc:
        raise InvalidSerialError(str(exc)) from exc

    norm = normalize_serial(raw_serial)
    try:
        with serial_xact_lock(session, norm):
            devices = list(
                session.scalars(
                    select(Device).where(
                        Device.serial_norm == norm,
                        Device.status == STATUS_ACTIVE,
                    )
                )
            )
            if len(devices) < 2:
                raise NoDuplicatesError(
                    f"序列号 {raw_serial} 下没有需要归并的重号在役设备"
                )

            keep = next((d for d in devices if d.id == keep_device_id), None)
            if keep is None:
                raise NoDuplicatesError(
                    f"保留的设备 ID {keep_device_id} 不属于序列号 {raw_serial} 的重号组"
                )

            removed = [d for d in devices if d.id != keep.id]

            # 迁移条数 = 各被移除设备名下的检修计数之和（含归并提交前
            # 已成功写入的并发补录）；只读设备行，不触碰检修表
            migrated = sum(d.maintenance_count for d in removed)

            for device in removed:
                device.status = STATUS_REMOVED
                device.merged_into_id = keep.id

            session.flush()
            session.commit()
            return {
                "kept_device_id": keep.id,
                "removed_device_ids": [d.id for d in removed],
                "migrated_maintenance_count": migrated,
            }
    except (NoDuplicatesError, InvalidSerialError):
        session.rollback()
        raise
    except Exception:
        # 归并失败整组保持原状
        session.rollback()
        raise


# ---------------------------------------------------------------------------
# 数据库级唯一约束
# ---------------------------------------------------------------------------
def get_unique_index_status(session: Session) -> dict:
    row = session.execute(
        select(
            func.to_regclass("public.devices"),
        )
    ).first()
    if row is None or row[0] is None:
        return {
            "index_name": UNIQUE_INDEX_NAME,
            "exists": False,
            "is_valid": False,
            "is_unique": False,
        }

    info = session.execute(
        text(
            """
            SELECT i.indisunique, i.indisvalid
            FROM pg_index i
            JOIN pg_class c ON c.oid = i.indexrelid
            WHERE c.relname = :name
            """
        ),
        {"name": UNIQUE_INDEX_NAME},
    ).first()
    if info is None:
        return {
            "index_name": UNIQUE_INDEX_NAME,
            "exists": False,
            "is_valid": False,
            "is_unique": False,
        }
    return {
        "index_name": UNIQUE_INDEX_NAME,
        "exists": True,
        "is_valid": bool(info[1]),
        "is_unique": bool(info[0]),
    }


def enable_unique_constraint(session: Session) -> dict:
    """重号清零后启用数据库级部分唯一索引。

    使用 CREATE INDEX CONCURRENTLY：建索引期间不阻塞正常登记；
    失败会留下 invalid 索引，下次调用自动清理重建，可反复重试。
    应用层咨询锁查重在启用前后始终生效，重号仍会被拦截。
    """
    status = get_unique_index_status(session)
    if status["exists"] and status["is_valid"] and status["is_unique"]:
        return status

    # 启用前再确认一次重号是否已清完
    remaining = find_duplicate_groups(session)
    if remaining:
        raise DuplicatesRemainingError(
            f"仍有 {len(remaining)} 组重号未清理，无法启用唯一约束"
        )

    # CONCURRENTLY 会等待所有在跑事务结束，先结束本请求会话的只读事务
    session.rollback()

    # CONCURRENTLY 不能在事务块内执行，使用独立的 autocommit 连接
    connection = session.bind.connect()
    raw_conn = connection.connection.dbapi_connection
    raw_conn.autocommit = True
    try:
        # 兜底：避免长事务导致 CONCURRENTLY 无限等待；失败后可重试
        connection.execute(text("SET lock_timeout = '5s'"))
        connection.execute(text("SET statement_timeout = '60s'"))
        # 清理上一次失败遗留的 invalid 索引（IF EXISTS 保证可重试）
        connection.execute(
            text(f"DROP INDEX IF EXISTS {UNIQUE_INDEX_NAME}")
        )
        connection.execute(
            text(
                f"""
                CREATE UNIQUE INDEX CONCURRENTLY {UNIQUE_INDEX_NAME}
                ON devices (serial_norm)
                WHERE status = 'active'
                """
            )
        )
    except Exception as exc:  # 建索引失败（例如启用期间产生了新重号）
        connection.close()
        raise UniqueIndexBuildError(
            f"唯一索引创建失败，可在清理重号后重试：{exc}"
        ) from exc
    finally:
        if not connection.closed:
            connection.close()

    new_status = get_unique_index_status(session)
    if not (new_status["exists"] and new_status["is_valid"]):
        raise UniqueIndexBuildError(
            "唯一索引创建后仍为 invalid，说明存在重号；请清理后重试"
        )
    return new_status
