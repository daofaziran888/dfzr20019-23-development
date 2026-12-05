"""复测更正模块：把更正工作流接入统一资源路由 ``/api/reading_correction``。

持久化与竞争裁决由 ``app.correction_feature`` 的工作流库负责；本服务只做
通用资源契约（列表/详情/登记/分页）的适配，使更正申请与其他业务模块一样
可以通过 ``/api/{module}`` 与 ``/api/intake/{module}`` 办理。
"""
from __future__ import annotations

from typing import Any

from app import correction_feature as cf
from app.services.base import BaseModuleService


class ReadingCorrectionService(BaseModuleService):
    MODULE = "reading_correction"
    ENTITY = "复测更正"
    OPERATION_TERM = "提交复测更正"
    ACTION_HOLD = None
    LIST_FIELDS = [
        "更正申请编号",
        "更正编号",
        "读数编号",
        "传感器编号",
        "采样时段",
        "原值",
        "原单位",
        "新值",
        "新单位",
        "新值版本",
        "状态",
        "更正回执",
        "采集员",
        "提交时刻",
        "更正原因",
    ]
    REQUIRED_FIELDS = ["读数编号", "新值"]
    STATUS_ORDER = ["已提交", "有效", "已失效"]
    ACTION_RULES = {}
    NEGATIVE_ACTIONS: list[str] = []

    def list_entries(
        self,
        *,
        filters: dict[str, str] | None = None,
        keyword: str | None = None,
        status: str | None = None,
        page: int = 1,
        size: int = 20,
    ) -> tuple[list[dict[str, Any]], int]:
        rows = cf.list_corrections()
        for field, expected in (filters or {}).items():
            if field in self.LIST_FIELDS and expected:
                rows = [
                    row for row in rows
                    if expected.casefold() in str(row.get(field, "")).casefold()
                ]
        if keyword:
            needle = keyword.casefold()
            rows = [
                row for row in rows
                if any(
                    needle in str(row.get(field, "")).casefold()
                    for field in ("更正申请编号", "更正编号", "读数编号", "更正回执")
                )
            ]
        if status:
            rows = [row for row in rows if row.get("状态") == status or row.get("status") == status]
        total = len(rows)
        start = (page - 1) * size
        page_rows = rows[start:start + size]
        # 通用列表契约要求每条记录带整数 id。
        for row in page_rows:
            row.setdefault("id", row.get("更正编号"))
        return page_rows, total

    def get_entry(self, entry_id: int) -> dict[str, Any] | None:
        try:
            return cf.get_correction_by_ref(str(entry_id))
        except Exception:
            return None

    def create_entry(
        self, values: dict[str, Any]
    ) -> tuple[dict[str, Any] | None, list[str]]:
        missing = [
            field for field in self.REQUIRED_FIELDS
            if not str(values.get(field) or values.get(_ENGLISH.get(field, "")) or "").strip()
        ]
        if missing:
            return None, missing
        view = cf.submit_correction(values)
        # 通用资源/intake 登记路径没有外层 store.edit 事务，可安全镜像台账当前值。
        cf.sync_reading_to_workbench(view)
        return view, []


_ENGLISH = {
    "读数编号": "reading_code",
    "新值": "new_value",
}
