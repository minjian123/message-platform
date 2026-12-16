"""消息平台用量列清单（05-1 / 07B `02_08`）：**声明即唯一来源**。

四列固定为「主题数 / 分区数 / 消息存储 / 今日投递量」，与 `msg_tenant_usage` 的 `allowlist` 四键
闭合；限额 / 状态 / 预警不属于本清单，归 05-2 配额任务。

**为什么不再手写常量**：列定义（键 / 展示名 / 类型 / 顺序）现在只在自持清单
`deploy/registry/msg.toml` 的 `[[product_forms]]`（业务码 `msg_usage`）里维护——落库由平台通用种子
`seed-product-forms` 在平台进程执行，本仓按注册表视图读回。代码里再存一份清单必然与声明漂移
（`02_07` 期间就出现过「代码有列、库里无字段」的错位）。

**未装载声明时**：返回空列清单（端点 `columns` 为空、不伪造列），由调用方按降级口径处理。
"""

from dataclasses import dataclass
from typing import cast

from bms_core.core.concurrent import ConcurrentStableDict, ConcurrentStableList
from bms_core.core.objects import BaseValueObject
from bms_core.services.module_registry import product_form_record

__all__ = ["PRODUCT_KEY", "USAGE_FORM_CODE", "UsageColumn", "column_payloads", "usage_columns", "usage_row"]

PRODUCT_KEY = "msg"
"""本产品键（表单声明归属）。"""

USAGE_FORM_CODE = "msg_usage"
"""用量表单的业务码（`[[product_forms]] code`）。"""


@dataclass(frozen=True)
class UsageColumn(BaseValueObject):
    """用量投影的一列（不可变）。

    Attributes:
        key: 列键（＝ `sys_field.field_key` ＝ `allowlist` 字段名）。
        label: 展示名（＝ `sys_field.name`）。
        field_type: 平台字段类型语义键（声明里的 `type`）。
        sort: 展示顺序（声明里的 `sort`，升序）。
    """

    key: str
    label: str
    field_type: str = "number"
    sort: int = 0


def usage_columns() -> ConcurrentStableList[UsageColumn]:
    """按声明派生用量列（只取 `status = enabled`，按 `sort` 升序、同值保持声明顺序）。

    Returns:
        ConcurrentStableList[UsageColumn]: 列清单；未装载声明时为空列表。
    """
    record = product_form_record(PRODUCT_KEY, USAGE_FORM_CODE)
    if record is None:
        return ConcurrentStableList()
    enabled: ConcurrentStableList[UsageColumn] = ConcurrentStableList(
        UsageColumn(key=field.field_key, label=field.name, field_type=field.type, sort=field.sort)
        for field in record.fields
        if field.status == "enabled"
    )
    return ConcurrentStableList(sorted(enabled, key=lambda column: column.sort))


def column_payloads() -> ConcurrentStableList[ConcurrentStableDict[str, str]]:
    """端点 `columns` 字段的载荷（只暴露键与展示名）。

    Returns:
        ConcurrentStableList[ConcurrentStableDict[str, str]]: `[{key, label}, ...]`，按声明顺序；
        调用方在 JSON 边界再转普通 `dict`。
    """
    return ConcurrentStableList(
        ConcurrentStableDict({"key": column.key, "label": column.label}) for column in usage_columns()
    )


def usage_row(snapshot: object) -> ConcurrentStableDict[str, int | None]:
    """把用量快照装配成一行列值（键序与 `usage_columns()` 一致）。

    这是 05-1 投影端点与 06-8 管理面端点**共用的唯一装配**：不重算、不另起口径，
    快照缺该属性时该列为 `None`（与「不可用」语义一致）。

    Args:
        snapshot: 用量快照（`UsageSnapshot`）。

    Returns:
        ConcurrentStableDict[str, int | None]: 列键 → 值。
    """
    values: ConcurrentStableDict[str, int | None] = ConcurrentStableDict()
    for column in usage_columns():
        values[column.key] = cast("int | None", getattr(snapshot, column.key, None))
    return values
