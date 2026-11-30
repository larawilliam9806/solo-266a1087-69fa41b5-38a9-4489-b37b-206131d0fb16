"""ORM 模型：设备与检修记录。"""
import uuid
from datetime import datetime

from sqlalchemy import DateTime, ForeignKey, Index, Integer, String, Text, Uuid, func
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.database import Base

STATUS_ACTIVE = "active"
STATUS_REMOVED = "removed"


class Device(Base):
    __tablename__ = "devices"
    __table_args__ = (
        # 普通索引，加速按归一化序列号查重；重号清零后可再建唯一索引
        Index("ix_devices_serial_norm", "serial_norm"),
        Index("ix_devices_status", "status"),
        # 归并别名查询：按保留 ID 反查全组被移除设备
        Index("ix_devices_merged_into_id", "merged_into_id"),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    # 登记时的原始序列号（保留大小写）
    serial: Mapped[str] = mapped_column(String(128), nullable=False)
    # 归一化序列号（大写），查重忽略大小写
    serial_norm: Mapped[str] = mapped_column(String(128), nullable=False)
    status: Mapped[str] = mapped_column(
        String(16), nullable=False, default=STATUS_ACTIVE
    )
    # 被归并移除时，记录保留方设备 ID
    merged_into_id: Mapped[uuid.UUID | None] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey("devices.id", ondelete="SET NULL"),
        nullable=True,
    )
    # 该设备名下检修记录的物理条数。由检修登记在同一事务内 +1 维护，
    # 历史数据由启动迁移一次性回填；归并直接读它，不再扫描检修表。
    maintenance_count: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
        onupdate=func.now(),
    )

    # 注意：不要给该关系配置 selectin 等急加载策略——
    # 否则每次加载设备（含归并）都会顺带扫描检修表。
    # 详情接口按 merged_into_id 别名显式归组查询，不依赖此关系。
    maintenances: Mapped[list["Maintenance"]] = relationship(
        back_populates="device"
    )


class Maintenance(Base):
    __tablename__ = "maintenances"
    __table_args__ = (
        Index("ix_maintenances_device_id", "device_id"),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    device_id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey("devices.id", ondelete="RESTRICT"),
        nullable=False,
    )
    description: Mapped[str] = mapped_column(Text, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )

    device: Mapped[Device] = relationship(back_populates="maintenances")
