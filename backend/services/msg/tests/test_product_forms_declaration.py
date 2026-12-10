"""产品表单声明（第十一类记录，Kiwi 3525）：msg 侧声明、视图派生与空视图降级。

为什么这层要测：用量列定义**只在自持清单里维护**（`[[product_forms]]` 业务码 `msg_usage`），
代码按注册表视图读回。三件事必须锁住——清单四字段与 `allowlist` 四键闭合、视图为空时端点
不伪造列、声明顺序即展示顺序（`sort` 升序）。
"""

from __future__ import annotations

from pathlib import Path

import pytest
from bms_core.registry.products import load_product_manifest
from bms_core.services.module_registry import (
    product_form_record,
    register_product_form_records,
    reset_product_form_records,
)

from bms_msg.usage.columns import PRODUCT_KEY, USAGE_FORM_CODE, column_payloads, usage_columns

pytestmark = pytest.mark.kiwi_id(3525)

_MANIFEST = Path(__file__).resolve().parents[4] / "deploy" / "registry" / "msg.toml"
"""本仓自持清单。"""


def test_declaration_carries_four_usage_fields(declared_forms: None) -> None:
    """清单声明业务码 `msg_usage` + 四字段，键序与 `sort` 一致。"""
    record = product_form_record(PRODUCT_KEY, USAGE_FORM_CODE)

    assert record is not None
    assert record.name == "消息平台用量"
    assert record.form_key == "business"
    assert [field.field_key for field in record.fields] == [
        "topic_count",
        "partition_count",
        "storage_bytes",
        "delivered_today",
    ]
    assert [field.sort for field in record.fields] == [1, 2, 3, 4]
    assert {field.type for field in record.fields} == {"number"}


def test_columns_derive_from_declaration(declared_forms: None) -> None:
    """列派生与声明一致（键 / 展示名 / 类型 / 顺序）。"""
    columns = usage_columns()

    assert [column.key for column in columns] == [
        "topic_count",
        "partition_count",
        "storage_bytes",
        "delivered_today",
    ]
    assert [column.label for column in columns] == ["主题数", "分区数", "消息存储", "今日投递量"]
    assert [column.field_type for column in columns] == ["number", "number", "number", "number"]


def test_declaration_closes_with_data_source_allowlist(declared_forms: None) -> None:
    """声明四键与数据源 `allowlist` 闭合（同一份清单内自洽）。"""
    manifest = load_product_manifest(_MANIFEST)
    allowlist = next(
        record.allowlist for record in manifest.data_sources if record.data_source_key == "msg_tenant_usage"
    )

    assert list(allowlist) == [column.key for column in usage_columns()]


def test_columns_empty_when_declaration_not_loaded() -> None:
    """视图为空时列清单与载荷都为空（不伪造列，由调用方按降级口径处理）。"""
    reset_product_form_records()
    try:
        assert len(usage_columns()) == 0
        assert len(column_payloads()) == 0
    finally:
        register_product_form_records(load_product_manifest(_MANIFEST).product_forms)
