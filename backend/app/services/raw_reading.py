"""原始读数领域服务：字段、状态和动作来自业务配置，数据处理骨架由基类复用；
复测更正动作分派到 ``app.correction_feature``，更正必须指向同一设备与采样时段，
原值以版本形式保留。"""
from __future__ import annotations

from typing import Any

from app import correction_feature as cf
from app.services.base import BaseModuleService
from app.store import store

CORRECTION_ACTIONS = {
    "提交复测更正": "submit_correction",
    "复测更正": "submit_correction",
    "提交更正": "submit_correction",
    "更正提交": "submit_correction",
    "复测提交": "submit_correction",
    "提交复测": "submit_correction",
}


class RawReadingService(BaseModuleService):
    MODULE = "raw_reading"
    ENTITY = "采集读数"
    OPERATION_TERM = "持久化读数"
    ACTION_HOLD = None
    LIST_FIELDS = ["传感器编号", "采集时刻", "数值", "单位", "登记编号", "负责人", "生效版本", "备注说明"]
    REQUIRED_FIELDS = ["传感器编号", "采集时刻", "数值"]
    STATUS_ORDER = ["草稿", "待确认", "已确认", "已撤回"]
    ACTION_RULES = {"持久化读数": "已确认", "提交确认": "待确认", "撤回记录": "已撤回"}
    NEGATIVE_ACTIONS = ["撤回记录"]

    def _run_action(
        self, entry_id: int, action: str, payload: Any = None
    ) -> tuple[dict[str, Any] | None, str]:
        if action not in CORRECTION_ACTIONS:
            return super()._run_action(entry_id, action, payload)

        entry = store.find(self.MODULE, entry_id)
        if entry is None:
            return None, f"{self.ENTITY} {entry_id} 不存在或已归档"

        values: dict[str, Any] = {}
        if payload is not None:
            values = dict(getattr(payload, "values", None) or {})
            for key, value in (getattr(payload, "__pydantic_extra__", None) or {}).items():
                values.setdefault(key, value)

        # 更正身份默认取自该读数台账行本身，确保指向同一设备和采样时段。
        reason = values.get("更正原因") or values.get("reason")
        if not reason and payload is not None:
            reason = getattr(payload, "remark", None)
        body_values = {
            "读数编号": entry.get("登记编号") or entry.get("id"),
            "传感器编号": values.get("传感器编号") or values.get("device_id") or entry.get("传感器编号"),
            "采样时段": values.get("采样时段") or values.get("采集时刻") or values.get("period") or entry.get("采集时刻"),
            "单位": values.get("单位") or values.get("new_unit") or entry.get("单位"),
            "更正申请编号": values.get("更正申请编号") or values.get("request_key"),
            "采集员": values.get("采集员") or values.get("submitter") or entry.get("负责人"),
            "更正原因": reason,
        }
        new_value = values.get("新值") or values.get("复测值") or values.get("new_value") or values.get("value")
        if new_value is None or str(new_value).strip() == "":
            return entry, "提交复测更正缺少新值（values.新值 / 复测值）"
        body_values["新值"] = new_value
        body = cf.CorrectionSubmitBody.model_validate(body_values)
        view = cf.submit_correction(body)

        # 把更正凭据与最新版本镜像到通用读数记录上。
        entry["最新更正"] = view
        entry["最新更正回执"] = view["更正回执"]
        entry["当前有效版本"] = view["新值版本"]
        entry["数值"] = view["新值"]
        if view.get("新单位"):
            entry["单位"] = view["新单位"]
        entry["生效版本"] = f"v{view['新值版本']}（{view['更正编号']}）"
        return entry, (
            f"读数 {view['读数编号']} 的复测更正已提交（申请编号 {view['更正申请编号']}）："
            f"原值 {view['原值']}{view['原单位'] or ''} 保留为 v1，"
            f"新值 {view['新值']}{view['新单位'] or ''} 为 v{view['新值版本']}，"
            f"更正回执 {view['更正回执']}；"
            "重复提交同一申请只返回同一版本，已送审批次不会被重写。"
        )
