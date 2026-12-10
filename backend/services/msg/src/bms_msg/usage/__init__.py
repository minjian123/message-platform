"""消息平台用量投影（05-1 / 07B `02_08`）：列口径的唯一事实源。

`usage/columns.py` 的列定义**不在代码里手写**——它取自本仓自持清单
`deploy/registry/msg.toml` 的 `[[product_forms]]`（业务码 `msg_usage`），经注册表视图读回；
落库由平台通用种子 `seed-product-forms` 在平台进程执行。`usage/columns.py` 同时被两处消费：

- 取数端点（`bms_msg.api.admin.quota`）→ `columns[].key/label`；
- 测试 → 断言端点列与声明（`sys_field`）完全一致。

列派生逻辑放在 `backend/services/` 顶层之外：端点与测试只依赖 `bms_msg`，避免与 bms 的顶层
`services` 包撞名。
"""

from bms_msg.usage.columns import (
    PRODUCT_KEY,
    USAGE_FORM_CODE,
    UsageColumn,
    column_payloads,
    usage_columns,
)

__all__ = ["PRODUCT_KEY", "USAGE_FORM_CODE", "UsageColumn", "column_payloads", "usage_columns"]
