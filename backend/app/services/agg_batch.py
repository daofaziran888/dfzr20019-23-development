"""归集批次领域服务：基础字段/状态骨架复用基类，更正归集工作流分派到
``app.correction_feature``，使通用动作接口 ``POST /api/agg_batch/{id}/actions``
也能办理选读数、归集确认、按新值重办、下一版与送审。"""
from __future__ import annotations

from typing import Any

from app import correction_feature as cf
from app.services.base import BaseModuleService
from app.store import store


WORKFLOW_ACTIONS: dict[str, str] = {
    "选择读数": "select",
    "选入读数": "select",
    "添加读数": "select",
    "登记选读": "select",
    "归集确认": "confirm",
    "确认归集": "confirm",
    "批次确认": "confirm",
    "首次确认": "confirm",
    "确认批次": "confirm",
    "核对更正凭据": "check",
    "核对凭据": "check",
    "更正凭据核对": "check",
    "按新值重办": "redo",
    "重办": "redo",
    "更正重办": "redo",
    "重新确认": "redo",
    "按值6重办": "redo",
    "下一版": "next_version",
    "创建下一版": "next_version",
    "下一版批次": "next_version",
    "送审": "submit_review",
    "提交送审": "submit_review",
    "送审确认": "submit_review",
    "提交评估": "submit_review",
    "归集送审": "submit_review",
}


def apply_receipt_to_entry(entry: dict[str, Any], receipt: dict[str, Any]) -> None:
    """把确认回执结论镜像到通用批次记录，保证 GET /api/agg_batch/{id} 也能说明依据。"""
    entry["确认回执"] = receipt
    entry["回执编号"] = receipt.get("receipt_no")
    entry["确认决定"] = receipt.get("decision")
    used = receipt.get("used") or []
    entry["归集用值"] = "、".join(
        f"{item.get('读数编号') or item.get('reading_code')}="
        f"{item.get('用值') or item.get('value')}"
        f"{item.get('单位') or item.get('unit') or ''}"
        for item in used
    )
    if receipt.get("ok"):
        entry["status"] = "已确认"
        entry["pending"] = False
        entry["abnormal"] = False
    else:
        entry["status"] = "待确认"
        entry["pending"] = True
        entry["abnormal"] = True


def apply_selections_to_entry(entry: dict[str, Any], selections: list[dict[str, Any]]) -> None:
    entry["已选读数"] = [
        {
            "读数编号": s.get("读数编号"),
            "传感器编号": s.get("传感器编号"),
            "采样时段": s.get("采样时段"),
            "绑定版本": s.get("绑定版本"),
            "绑定用值": s.get("绑定用值"),
            "单位": s.get("绑定单位"),
            "存在更新更正": s.get("存在更新更正"),
        }
        for s in selections
    ]


class AggBatchService(BaseModuleService):
    MODULE = "agg_batch"
    ENTITY = "归集批次"
    OPERATION_TERM = "生成批次"
    ACTION_HOLD = None
    LIST_FIELDS = ["覆盖桥段", "时间窗口", "采读数", "批次状态", "登记编号", "负责人", "生效版本", "备注说明"]
    REQUIRED_FIELDS = ["覆盖桥段", "时间窗口", "采读数"]
    STATUS_ORDER = ["草稿", "待确认", "已确认", "已撤回"]
    ACTION_RULES = {"生成批次": "已确认", "提交确认": "待确认", "撤回记录": "已撤回"}
    NEGATIVE_ACTIONS = ["撤回记录"]

    def _batch_code(self, entry: dict[str, Any], entry_id: int) -> str:
        return str(entry.get("登记编号") or entry.get("批次编号") or entry_id).strip()

    def _run_action(
        self, entry_id: int, action: str, payload: Any = None
    ) -> tuple[dict[str, Any] | None, str]:
        kind = WORKFLOW_ACTIONS.get(action)
        if kind is None:
            return super()._run_action(entry_id, action, payload)

        entry = store.find(self.MODULE, entry_id)
        if entry is None:
            return None, f"{self.ENTITY} {entry_id} 不存在或已归档"
        code = self._batch_code(entry, entry_id)
        values: dict[str, Any] = {}
        if payload is not None:
            values = dict(getattr(payload, "values", None) or {})
            # 兼容把工作流参数直接放在动作体顶层的调用方（extra=allow）。
            for key, value in (getattr(payload, "__pydantic_extra__", None) or {}).items():
                values.setdefault(key, value)
        actor = values.get("actor") or values.get("确认人") or getattr(payload, "remark", None)

        if kind == "select":
            body = cf.SelectBody.model_validate(values) if values else cf.SelectBody()
            items = cf._items_from_body(body)
            [cf.select_reading(code, item) for item in items]
            apply_selections_to_entry(entry, self._conn_selections(code))
            return entry, f"已将 {len(items)} 条读数选入批次 {code}，值版本绑定与更正凭据已记录"

        if kind == "check":
            report = cf.check_credentials(code)
            entry["更正凭据核对"] = report
            return entry, report["message"]

        if kind == "confirm":
            receipt = cf.confirm_batch(code, actor=actor)
            apply_receipt_to_entry(entry, receipt)
            return entry, receipt["message"]

        if kind == "redo":
            result = cf.redo_batch(code, actor=actor)
            apply_receipt_to_entry(entry, result["receipt"])
            return entry, result["message"]

        if kind == "next_version":
            new_code = values.get("new_batch_code") or values.get("新批次编号")
            auto_confirm = bool(values.get("confirm", False))
            view = cf.create_next_version(
                code, str(new_code) if new_code else None,
                auto_confirm=auto_confirm, actor=actor,
            )
            entry["下一版批次"] = view
            return entry, view.get("message") or f"已创建下一版批次 {view['batch_code']}"

        if kind == "submit_review":
            submission = cf.submit_review(code, actor=actor)
            entry["status"] = "已送审"
            entry["pending"] = False
            entry["abnormal"] = False
            entry["批次状态"] = "已送审"
            entry["送审回执"] = submission["receipt_no"]
            entry["送审结果"] = submission["review_result"]
            return entry, f"批次 {code} 已送审，送审依据冻结自回执 {submission['receipt_no']}"

        return super()._run_action(entry_id, action, payload)

    @staticmethod
    def _conn_selections(code: str) -> list[dict[str, Any]]:
        with cf.database() as conn:
            return cf.list_selection_views(conn, code)
