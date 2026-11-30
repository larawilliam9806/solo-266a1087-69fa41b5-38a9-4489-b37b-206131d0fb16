"""轻量 schema 迁移：在 create_all 之外兼容既有数据卷。

`Base.metadata.create_all` 只能建新表/新索引，无法给已有表加列。
这里的幂等 DDL 在每次启动时执行（seed 与 API lifespan 均调用）：

1. 为既有 `devices` 表补 `maintenance_count` 列；
2. 从检修表一次性回填历史计数（仅启动时执行一次，不在任何请求路径上；
   归并请求本身绝不扫描检修表）；
3. 补 `merged_into_id` 索引（归并别名反查用）。

全部语句幂等，可随容器反复重启安全执行。
"""
from sqlalchemy import text
from sqlalchemy.engine import Engine

MIGRATIONS = [
    # 1. 既有数据卷的 devices 表补列（新库由 create_all 建好，此句跳过）
    "ALTER TABLE devices ADD COLUMN IF NOT EXISTS maintenance_count integer",
    # 2. 一次性回填历史检修计数；只处理尚未回填（NULL）的行，重跑为空操作
    """
    UPDATE devices d
    SET maintenance_count = s.cnt
    FROM (
        SELECT device_id, count(*) AS cnt
        FROM maintenances
        GROUP BY device_id
    ) s
    WHERE d.id = s.device_id AND d.maintenance_count IS NULL
    """,
    "UPDATE devices SET maintenance_count = 0 WHERE maintenance_count IS NULL",
    # 3. 与 ORM 定义对齐：默认值与非空约束
    "ALTER TABLE devices ALTER COLUMN maintenance_count SET DEFAULT 0",
    "ALTER TABLE devices ALTER COLUMN maintenance_count SET NOT NULL",
    # 4. 归并别名反查索引（既有数据卷补齐；新库由 create_all 建好）
    "CREATE INDEX IF NOT EXISTS ix_devices_merged_into_id "
    "ON devices (merged_into_id)",
]


def run_migrations(engine: Engine) -> None:
    """在 create_all 之后执行幂等增量迁移。"""
    with engine.begin() as conn:
        for statement in MIGRATIONS:
            conn.execute(text(statement))
