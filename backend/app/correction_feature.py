"""复测更正与归集确认的一致性工作流（R81/B81 场景）。

设计要点
--------
1. 更正申请以 ``申请编号`` 为幂等键：重复提交同一申请只返回同一更正记录与同一
   新值版本；同键不同内容返回 409。
2. 更正身份是 ``(传感器编号, 采样时段)``：读数编号 R81 只是台账代号，另一台设备
   上的同号读数不会共享更正结果。
3. 读数值版本只追加：v1 保留原值/原单位/原始凭证，复测生成 v2 并携带更正回执；
   旧值、旧单位、回执均可独立取回。
4. 批次选定时绑定当时的值版本快照；归集确认在单个 SQLite 写事务内核对全部已选
   读数的更正凭据，产出不可变回执：
   - 确认事务先于更正提交：回执 ``confirmed_original``，冻结值 4；
   - 更正先生效而选择仍绑旧版：回执 ``blocked_correction``，明确需按新值 6 重办；
   - 重办/下一版绑定新版本后：回执 ``confirmed_corrected``，冻结值 6。
5. 送审结果只能由确认回执冻结的依据生成，因此回执与送审不可能一个说 4、一个按 6；
   已送审批次锁定，任何更正都不重写其回执与送审结果。

状态与中文业务字段同时出现在返回体中，便于通用资源路由、OpenAPI 调用方与
场景核验脚本按任一命名习惯取用。
"""
from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import sqlite3
import time
import uuid
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from typing import Any

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, ConfigDict, Field, model_validator

logger = logging.getLogger("correction")

router = APIRouter(tags=["复测更正"])
batch_router = APIRouter(tags=["归集确认"])

# ---------------------------------------------------------------------------
# 存储
# ---------------------------------------------------------------------------

SCHEMA = """
CREATE TABLE IF NOT EXISTS corrections (
    id INTEGER PRIMARY KEY,
    request_key TEXT UNIQUE NOT NULL,
    correction_no TEXT UNIQUE NOT NULL,
    reading_code TEXT NOT NULL,
    device_id TEXT NOT NULL,
    period TEXT NOT NULL,
    identity_key TEXT NOT NULL,
    old_value TEXT NOT NULL DEFAULT '',
    old_unit TEXT NOT NULL DEFAULT '',
    new_value TEXT NOT NULL,
    new_value_num REAL,
    new_unit TEXT NOT NULL DEFAULT '',
    version_no INTEGER NOT NULL,
    receipt_no TEXT UNIQUE NOT NULL,
    submitter TEXT NOT NULL DEFAULT '',
    reason TEXT NOT NULL DEFAULT '',
    payload_hash TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT '有效',
    created_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS value_versions (
    id INTEGER PRIMARY KEY,
    identity_key TEXT NOT NULL,
    reading_code TEXT NOT NULL,
    version_no INTEGER NOT NULL,
    value_text TEXT NOT NULL,
    value_num REAL,
    unit TEXT NOT NULL DEFAULT '',
    origin TEXT NOT NULL,
    correction_id INTEGER,
    receipt_no TEXT NOT NULL DEFAULT '',
    note TEXT NOT NULL DEFAULT '',
    created_at REAL NOT NULL,
    UNIQUE(identity_key, version_no)
);
CREATE TABLE IF NOT EXISTS batches (
    batch_code TEXT PRIMARY KEY,
    batch_id INTEGER,
    status TEXT NOT NULL DEFAULT '草稿',
    latest_receipt_no TEXT NOT NULL DEFAULT '',
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS selections (
    id INTEGER PRIMARY KEY,
    batch_code TEXT NOT NULL,
    reading_code TEXT NOT NULL,
    device_id TEXT NOT NULL,
    period TEXT NOT NULL,
    identity_key TEXT NOT NULL,
    first_value_text TEXT NOT NULL DEFAULT '',
    first_unit TEXT NOT NULL DEFAULT '',
    first_version_no INTEGER NOT NULL DEFAULT 1,
    pinned_value_text TEXT NOT NULL,
    pinned_unit TEXT NOT NULL DEFAULT '',
    pinned_version_no INTEGER NOT NULL,
    selected_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    UNIQUE(batch_code, reading_code)
);
CREATE TABLE IF NOT EXISTS receipts (
    id INTEGER PRIMARY KEY,
    receipt_no TEXT UNIQUE NOT NULL,
    batch_code TEXT NOT NULL,
    attempt INTEGER NOT NULL,
    decision TEXT NOT NULL,
    ok INTEGER NOT NULL,
    basis_json TEXT NOT NULL,
    message TEXT NOT NULL,
    actor TEXT NOT NULL DEFAULT '',
    created_at REAL NOT NULL,
    UNIQUE(batch_code, attempt)
);
CREATE TABLE IF NOT EXISTS submissions (
    batch_code TEXT PRIMARY KEY,
    receipt_no TEXT NOT NULL,
    result_json TEXT NOT NULL,
    created_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_corr_identity ON corrections(identity_key);
CREATE INDEX IF NOT EXISTS idx_sel_identity ON selections(identity_key);
CREATE INDEX IF NOT EXISTS idx_rec_batch ON receipts(batch_code, attempt);
"""


def correction_db_path() -> Path:
    return Path(os.environ.get("CORRECTION_DB", "runtime/correction.sqlite3"))


def workbench_db_path() -> Path:
    return Path(os.environ.get("WORKBENCH_DB", "runtime/workbench.sqlite3"))


@contextmanager
def database():
    """单个更正工作流库的写事务；所有竞争决策都在这种 IMMEDIATE 事务内完成。"""
    path = correction_db_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, timeout=10)
    conn.row_factory = sqlite3.Row
    try:
        conn.execute("PRAGMA busy_timeout=10000")
        conn.executescript(SCHEMA)
        with conn:
            conn.execute("BEGIN IMMEDIATE")
            yield conn
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# 通用工具
# ---------------------------------------------------------------------------

def now_ts() -> float:
    return time.time()


def iso_time(ts: float) -> str:
    return datetime.fromtimestamp(ts).astimezone().isoformat(timespec="seconds")


def norm_text(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, bool):
        return "1" if value else "0"
    return str(value).strip()


def value_pair(value: Any) -> tuple[str, float | None]:
    """把读数/更正值归一为 (规范文本, 数值)；非数字时数值为 None。"""
    if value is None:
        return "", None
    if isinstance(value, bool):
        return ("1" if value else "0"), None
    if isinstance(value, (int, float)):
        number = float(value)
        if number == int(number):
            return str(int(number)), number
        return str(value), number
    text = str(value).strip()
    try:
        number = float(text)
    except (ValueError, TypeError):
        return text, None
    if number == int(number):
        return str(int(number)), number
    return text, number


def identity_key(device_id: Any, period: Any) -> str:
    return f"{norm_text(device_id)}\x1f{norm_text(period)}"


def compact_json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


# ---------------------------------------------------------------------------
# 与台账（workbench modules JSON 文档库）的只读/镜像交互
# ---------------------------------------------------------------------------

def wb_read_rows(module: str) -> list[dict[str, Any]]:
    """直接读取 workbench.sqlite3 中某模块的 JSON 记录（已提交数据）。"""
    path = workbench_db_path()
    if not path.exists():
        return []
    try:
        conn = sqlite3.connect(path, timeout=10)
        try:
            row = conn.execute(
                "SELECT records FROM modules WHERE name=?", (module,)
            ).fetchone()
            return json.loads(row[0]) if row else []
        finally:
            conn.close()
    except (sqlite3.Error, json.JSONDecodeError) as exc:  # pragma: no cover
        logger.warning("读取台账模块 %s 失败：%s", module, exc)
        return []


def wb_update_rows(module: str, mutate) -> bool:
    """读-改-写一个台账模块文档；mutate(rows) 返回是否发生变更。"""
    path = workbench_db_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, timeout=10)
    try:
        conn.execute("PRAGMA busy_timeout=10000")
        conn.execute(
            "CREATE TABLE IF NOT EXISTS modules (name TEXT PRIMARY KEY, records TEXT NOT NULL)"
        )
        with conn:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute(
                "SELECT records FROM modules WHERE name=?", (module,)
            ).fetchone()
            rows: list[dict[str, Any]] = json.loads(row[0]) if row else []
            changed = bool(mutate(rows))
            if changed:
                conn.execute(
                    "INSERT INTO modules(name, records) VALUES (?, ?) "
                    "ON CONFLICT(name) DO UPDATE SET records=excluded.records",
                    (module, json.dumps(rows, ensure_ascii=False)),
                )
            return changed
    finally:
        conn.close()


def reading_candidates(reading_code: str) -> list[dict[str, Any]]:
    code = norm_text(reading_code)
    if not code:
        return []
    candidates = []
    for row in wb_read_rows("raw_reading"):
        if norm_text(row.get("登记编号")) == code or norm_text(row.get("id")) == code:
            candidates.append(row)
    return candidates


def _row_matches_identity(row: dict[str, Any], device_id: str, period: str) -> bool:
    if device_id and norm_text(row.get("传感器编号")) != device_id:
        return False
    if period and norm_text(row.get("采集时刻")) != period:
        return False
    return True


def resolve_target(
    reading_code: Any,
    device_id: Any = None,
    period: Any = None,
    old_value: Any = None,
    old_unit: Any = None,
) -> dict[str, str | int | None]:
    """把更正/选择请求解析到唯一的 (设备, 采样时段) 身份并取原值快照。"""
    code = norm_text(reading_code)
    if not code:
        raise HTTPException(status_code=422, detail="读数编号不能为空")
    device = norm_text(device_id)
    span = norm_text(period)
    candidates = reading_candidates(code)

    if device or span:
        matched = [r for r in candidates if _row_matches_identity(r, device, span)]
        if candidates and not matched:
            raise HTTPException(
                status_code=409,
                detail=(
                    f"更正指向的设备/采样时段与读数 {code} 的台账登记不一致："
                    f"台账中同号读数为 "
                    + "；".join(
                        f"传感器={norm_text(r.get('传感器编号'))}、时段={norm_text(r.get('采集时刻'))}"
                        for r in candidates
                    )
                    + "。更正必须指向同一设备和采样时段，另一台设备同号不能共享更正结果。"
                ),
            )
        if matched:
            row = matched[0]
            return {
                "device": norm_text(row.get("传感器编号")) or device,
                "period": norm_text(row.get("采集时刻")) or span,
                "old_value": norm_text(row.get("数值")) or value_pair(old_value)[0],
                "old_unit": norm_text(row.get("单位")) or norm_text(old_unit),
                "row_id": row.get("id"),
            }
        return {
            "device": device,
            "period": span,
            "old_value": value_pair(old_value)[0],
            "old_unit": norm_text(old_unit),
            "row_id": None,
        }

    if len(candidates) == 1:
        row = candidates[0]
        return {
            "device": norm_text(row.get("传感器编号")),
            "period": norm_text(row.get("采集时刻")),
            "old_value": norm_text(row.get("数值")),
            "old_unit": norm_text(row.get("单位")),
            "row_id": row.get("id"),
        }
    if len(candidates) > 1:
        raise HTTPException(
            status_code=409,
            detail=(
                f"读数编号 {code} 在台账中对应多台设备或多个采样时段；"
                "提交更正时必须明确传感器编号与采样时段，以锁定同一设备和采样时段。"
            ),
        )
    if not device or not span:
        raise HTTPException(
            status_code=422,
            detail=(
                f"读数 {code} 尚未在采集读数台账登记；更正必须提供传感器编号与采样时段，"
                "用于锁定同一设备和采样时段。"
            ),
        )
    return {
        "device": device,
        "period": span,
        "old_value": value_pair(old_value)[0],
        "old_unit": norm_text(old_unit),
        "row_id": None,
    }


# ---------------------------------------------------------------------------
# 请求模型（兼容中文业务字段与英文/常见别名）
# ---------------------------------------------------------------------------

_CORRECTION_ALIASES = {
    "申请编号": "request_key",
    "更正申请编号": "request_key",
    "请求编号": "request_key",
    "幂等键": "request_key",
    "request_key": "request_key",
    "idempotency_key": "request_key",
    "reading_code": "reading_code",
    "读数编号": "reading_code",
    "原始读数编号": "reading_code",
    "采集读数编号": "reading_code",
    "reading_id": "reading_code",
    "device_id": "device_id",
    "传感器编号": "device_id",
    "设备编号": "device_id",
    "设备号": "device_id",
    "sensor_id": "device_id",
    "period": "period",
    "采样时段": "period",
    "采集时刻": "period",
    "采样时间": "period",
    "时段": "period",
    "sampling_time": "period",
    "collected_at": "period",
    "new_value": "new_value",
    "新值": "new_value",
    "复测值": "new_value",
    "复测数值": "new_value",
    "更正后数值": "new_value",
    "corrected_value": "new_value",
    "value": "new_value",
    "old_value": "old_value",
    "原值": "old_value",
    "原数值": "old_value",
    "new_unit": "new_unit",
    "单位": "new_unit",
    "新单位": "new_unit",
    "计量单位": "new_unit",
    "unit": "new_unit",
    "submitter": "submitter",
    "采集员": "submitter",
    "提交人": "submitter",
    "申请人": "submitter",
    "负责人": "submitter",
    "operator": "submitter",
    "reason": "reason",
    "更正原因": "reason",
    "原因": "reason",
    "remark": "reason",
    "备注说明": "reason",
}


def _flatten_aliases(data: Any, alias_map: dict[str, str]) -> Any:
    if not isinstance(data, dict):
        return data
    out = dict(data)
    for key, value in data.items():
        canonical = alias_map.get(str(key))
        if canonical and out.get(canonical) in (None, "", []):
            out[canonical] = value
    return out


class CorrectionSubmitBody(BaseModel):
    model_config = ConfigDict(extra="ignore")

    request_key: str | None = Field(default=None)
    reading_code: str | None = Field(default=None)
    device_id: str | None = Field(default=None)
    period: str | None = Field(default=None)
    new_value: Any = Field(default=None)
    old_value: Any = Field(default=None)
    new_unit: str | None = Field(default=None)
    old_unit: str | None = Field(default=None)
    submitter: str | None = Field(default=None)
    reason: str | None = Field(default=None)

    @model_validator(mode="before")
    @classmethod
    def _accept_aliases(cls, data: Any) -> Any:
        return _flatten_aliases(data, _CORRECTION_ALIASES)

    @model_validator(mode="after")
    def _check_required(self) -> "CorrectionSubmitBody":
        if not norm_text(self.reading_code):
            raise ValueError("读数编号（reading_code）不能为空")
        if self.new_value is None or norm_text(self.new_value) == "":
            raise ValueError("复测新值（新值/new_value）不能为空")
        return self


_SELECT_ALIASES = dict(_CORRECTION_ALIASES)
_SELECT_ALIASES.update({
    "读数列表": "readings",
    "已选读数": "readings",
    "选入读数": "readings",
    "readings": "readings",
    "items": "readings",
    "刷新到最新版本": "refresh",
    "刷新版本": "refresh",
    "refresh": "refresh",
    "确认人": "actor",
    "分析员": "actor",
    "actor": "actor",
    "操作人": "actor",
})


class SelectItemBody(BaseModel):
    model_config = ConfigDict(extra="ignore")

    reading_code: str | None = None
    device_id: str | None = None
    period: str | None = None
    value: Any = None
    unit: str | None = None

    @model_validator(mode="before")
    @classmethod
    def _accept_aliases(cls, data: Any) -> Any:
        return _flatten_aliases(data, _SELECT_ALIASES)


class SelectBody(BaseModel):
    model_config = ConfigDict(extra="ignore")

    reading_code: str | None = None
    device_id: str | None = None
    period: str | None = None
    value: Any = None
    unit: str | None = None
    refresh: bool = False
    actor: str | None = None
    readings: list[Any] | None = None

    @model_validator(mode="before")
    @classmethod
    def _accept_aliases(cls, data: Any) -> Any:
        return _flatten_aliases(data, _SELECT_ALIASES)


class ConfirmBody(BaseModel):
    model_config = ConfigDict(extra="ignore")

    actor: str | None = Field(default=None)
    remark: str | None = Field(default=None)

    @model_validator(mode="before")
    @classmethod
    def _accept_aliases(cls, data: Any) -> Any:
        if isinstance(data, dict):
            out = dict(data)
            for key in ("确认人", "分析员", "操作人", "提交人"):
                if key in data and out.get("actor") is None:
                    out["actor"] = data[key]
            for key in ("备注", "说明", "remark"):
                if key in data and out.get("remark") is None:
                    out["remark"] = data[key]
            return out
        return data


class NextVersionBody(BaseModel):
    model_config = ConfigDict(extra="ignore")

    new_batch_code: str | None = Field(default=None)
    confirm: bool = False
    actor: str | None = Field(default=None)

    @model_validator(mode="before")
    @classmethod
    def _accept_aliases(cls, data: Any) -> Any:
        if isinstance(data, dict):
            out = dict(data)
            for key in ("新批次编号", "下一版批次号", "new_batch_code", "batch_code"):
                if key in data and out.get("new_batch_code") is None:
                    out["new_batch_code"] = data[key]
            for key in ("是否确认", "confirm"):
                if key in data and out.get("confirm") is None:
                    out["confirm"] = bool(data[key])
            for key in ("确认人", "分析员", "actor"):
                if key in data and out.get("actor") is None:
                    out["actor"] = data[key]
            return out
        return data


class BatchRegisterBody(BaseModel):
    model_config = ConfigDict(extra="ignore")

    values: dict[str, Any] | None = None

    @model_validator(mode="before")
    @classmethod
    def _wrap(cls, data: Any) -> Any:
        # 允许直接提交批次中文字段，也允许 {"values": {...}} 的通用资源包装。
        if isinstance(data, dict) and "values" not in data:
            return {"values": data}
        return data


# ---------------------------------------------------------------------------
# 视图序列化
# ---------------------------------------------------------------------------

def version_view(row: sqlite3.Row | dict[str, Any]) -> dict[str, Any]:
    get = row.__getitem__ if isinstance(row, sqlite3.Row) else row.get
    return {
        "id": get("id"),
        "身份标识": get("identity_key"),
        "identity_key": get("identity_key"),
        "读数编号": get("reading_code"),
        "reading_code": get("reading_code"),
        "版本号": get("version_no"),
        "version_no": get("version_no"),
        "值": get("value_text"),
        "value": get("value_text"),
        "数值": get("value_num"),
        "value_num": get("value_num"),
        "单位": get("unit"),
        "unit": get("unit"),
        "版本来源": get("origin"),
        "origin": get("origin"),
        "更正记录id": get("correction_id"),
        "correction_id": get("correction_id"),
        "凭证回执": get("receipt_no"),
        "receipt_no": get("receipt_no"),
        "说明": get("note"),
        "note": get("note"),
        "提交时刻": iso_time(get("created_at")),
        "created_at": get("created_at"),
    }


def correction_credential(conn: sqlite3.Connection, correction_id: int | None) -> dict[str, Any] | None:
    if not correction_id:
        return None
    row = conn.execute("SELECT * FROM corrections WHERE id=?", (correction_id,)).fetchone()
    if row is None:
        return None
    return correction_public(conn, dict(row))


def correction_public(
    conn: sqlite3.Connection,
    rec: dict[str, Any],
    *,
    replayed: bool = False,
) -> dict[str, Any]:
    versions = [
        version_view(r)
        for r in conn.execute(
            "SELECT * FROM value_versions WHERE identity_key=? ORDER BY version_no",
            (rec["identity_key"],),
        ).fetchall()
    ]
    affected = affected_batches(conn, rec["identity_key"])
    new_text = rec["new_value"]
    view = {
        "id": rec["id"],
        "更正申请编号": rec["request_key"],
        "request_key": rec["request_key"],
        "更正编号": rec["correction_no"],
        "correction_no": rec["correction_no"],
        "读数编号": rec["reading_code"],
        "reading_code": rec["reading_code"],
        "传感器编号": rec["device_id"],
        "device_id": rec["device_id"],
        "采样时段": rec["period"],
        "period": rec["period"],
        "设备时段标识": rec["identity_key"],
        "identity_key": rec["identity_key"],
        "原值": rec["old_value"],
        "old_value": rec["old_value"],
        "原单位": rec["old_unit"],
        "old_unit": rec["old_unit"],
        "新值": rec["new_value"],
        "new_value": rec["new_value"],
        "新值数值": rec["new_value_num"],
        "new_value_num": rec["new_value_num"],
        "新单位": rec["new_unit"],
        "new_unit": rec["new_unit"],
        "新值版本": rec["version_no"],
        "version_no": rec["version_no"],
        "状态": rec["status"],
        "status": rec["status"],
        "更正回执": rec["receipt_no"],
        "receipt_no": rec["receipt_no"],
        "采集员": rec["submitter"],
        "submitter": rec["submitter"],
        "更正原因": rec["reason"],
        "reason": rec["reason"],
        "提交时刻": iso_time(rec["created_at"]),
        "created_at": rec["created_at"],
        "重复提交": replayed,
        "replayed": replayed,
        "值版本历史": versions,
        "versions": versions,
        "受影响批次": affected,
        "affected_batches": affected,
        "下一版起用新值": {
            "版本号": rec["version_no"],
            "新值": new_text,
            "单位": rec["new_unit"],
            "更正编号": rec["correction_no"],
            "更正回执": rec["receipt_no"],
            "说明": (
                f"更正 {rec['correction_no']} 自值版本 v{rec['version_no']} 起生效；"
                "已以原值确认/已送审的历史批次保持原依据与回执不变，"
                "分析员对未确认批次按新值重办，或创建下一版批次后使用新值。"
            ),
        },
        "next_version": {
            "version_no": rec["version_no"],
            "value": new_text,
            "unit": rec["new_unit"],
            "correction_no": rec["correction_no"],
            "receipt_no": rec["receipt_no"],
        },
    }
    return view


def selection_view(conn: sqlite3.Connection, row: sqlite3.Row | dict[str, Any]) -> dict[str, Any]:
    get = row.__getitem__ if isinstance(row, sqlite3.Row) else row.get
    latest = conn.execute(
        "SELECT * FROM value_versions WHERE identity_key=? ORDER BY version_no DESC LIMIT 1",
        (get("identity_key"),),
    ).fetchone()
    pinned = conn.execute(
        "SELECT * FROM value_versions WHERE identity_key=? AND version_no=?",
        (get("identity_key"), get("pinned_version_no")),
    ).fetchone()
    stale = latest is not None and latest["version_no"] > get("pinned_version_no")
    correction = None
    if latest is not None and latest["origin"] == "复测更正" and latest["correction_id"]:
        correction = correction_credential(conn, latest["correction_id"])
    return {
        "id": get("id"),
        "批次编号": get("batch_code"),
        "batch_code": get("batch_code"),
        "读数编号": get("reading_code"),
        "reading_code": get("reading_code"),
        "传感器编号": get("device_id"),
        "device_id": get("device_id"),
        "采样时段": get("period"),
        "period": get("period"),
        "设备时段标识": get("identity_key"),
        "identity_key": get("identity_key"),
        "选入时值": get("first_value_text"),
        "first_value": get("first_value_text"),
        "选入时单位": get("first_unit"),
        "first_unit": get("first_unit"),
        "绑定版本": get("pinned_version_no"),
        "pinned_version_no": get("pinned_version_no"),
        "绑定用值": get("pinned_value_text"),
        "pinned_value": get("pinned_value_text"),
        "绑定单位": get("pinned_unit"),
        "pinned_unit": get("pinned_unit"),
        "当前最新版本": latest["version_no"] if latest else get("pinned_version_no"),
        "latest_version_no": latest["version_no"] if latest else get("pinned_version_no"),
        "当前有效值": latest["value_text"] if latest else get("pinned_value_text"),
        "latest_value": latest["value_text"] if latest else get("pinned_value_text"),
        "当前有效单位": latest["unit"] if latest else get("pinned_unit"),
        "latest_unit": latest["unit"] if latest else get("pinned_unit"),
        "存在更新更正": bool(stale),
        "correction_pending": bool(stale),
        "effective_correction": correction,
        "选入时刻": iso_time(get("selected_at")),
        "selected_at": get("selected_at"),
    }


def receipt_view(row: sqlite3.Row | dict[str, Any]) -> dict[str, Any]:
    get = row.__getitem__ if isinstance(row, sqlite3.Row) else row.get
    basis = json.loads(get("basis_json"))
    decision = get("decision")
    decision_label = {
        "confirmed_original": "以原值确认",
        "confirmed_corrected": "以复测新值确认",
        "blocked_correction": "未能确认：存在有效更正，需按新值重办",
    }.get(decision, decision)
    return {
        "id": get("id"),
        "回执编号": get("receipt_no"),
        "receipt_no": get("receipt_no"),
        "批次编号": get("batch_code"),
        "batch_code": get("batch_code"),
        "确认次序": get("attempt"),
        "attempt": get("attempt"),
        "确认决定": decision,
        "decision": decision,
        "决定说明": decision_label,
        "确认通过": bool(get("ok")),
        "ok": bool(get("ok")),
        "回执说明": get("message"),
        "message": get("message"),
        "确认人": get("actor"),
        "actor": get("actor"),
        "用值明细": basis.get("used", []),
        "used": basis.get("used", []),
        "更正凭据核对": basis.get("checks", []),
        "correction_checks": basis.get("checks", []),
        "确认依据": basis,
        "basis": basis,
        "回执时刻": iso_time(get("created_at")),
        "created_at": get("created_at"),
    }


def submission_view(row: sqlite3.Row | dict[str, Any]) -> dict[str, Any]:
    get = row.__getitem__ if isinstance(row, sqlite3.Row) else row.get
    result = json.loads(get("result_json"))
    return {
        "批次编号": get("batch_code"),
        "batch_code": get("batch_code"),
        "送审回执": get("receipt_no"),
        "receipt_no": get("receipt_no"),
        "送审结果": result,
        "review_result": result,
        "送审时刻": iso_time(get("created_at")),
        "created_at": get("created_at"),
    }


def affected_batches(conn: sqlite3.Connection, identity: str) -> list[dict[str, Any]]:
    rows = conn.execute(
        "SELECT DISTINCT batch_code FROM selections WHERE identity_key=?", (identity,)
    ).fetchall()
    result = []
    for row in rows:
        code = row["batch_code"]
        submission = conn.execute(
            "SELECT * FROM submissions WHERE batch_code=?", (code,)
        ).fetchone()
        receipt = conn.execute(
            "SELECT * FROM receipts WHERE batch_code=? ORDER BY attempt DESC LIMIT 1",
            (code,),
        ).fetchone()
        if submission:
            state = "已送审锁定（历史依据不可重写）"
            action = "该批送审结果按其确认回执冻结；新值只从下一版批次开始使用"
        elif receipt is not None and receipt["decision"] == "confirmed_original":
            state = "已以原值确认（历史批，回执冻结原值）"
            action = "保留该历史批；如需使用新值，请创建下一版批次或办理新批次"
        elif receipt is not None and receipt["decision"] == "blocked_correction":
            state = "首次确认未通过（等待按新值重办）"
            action = "对该批执行重办，绑定新值版本后再次归集确认"
        elif receipt is not None and receipt["decision"] == "confirmed_corrected":
            state = "已以新值确认"
            action = "可直接送审"
        else:
            state = "已选读数、尚未首次确认"
            action = "首次归集确认将核对该更正凭据；若选择仍绑旧版会被拦截并要求按新值重办"
        result.append({
            "批次编号": code,
            "batch_code": code,
            "批次状态": state,
            "state": state,
            "最新回执": receipt["receipt_no"] if receipt else "",
            "latest_receipt_no": receipt["receipt_no"] if receipt else "",
            "已送审": bool(submission),
            "submitted": bool(submission),
            "办理建议": action,
            "next_action": action,
        })
    return result


# ---------------------------------------------------------------------------
# 核心用例：提交更正（幂等）
# ---------------------------------------------------------------------------

def _content_hash(target: dict[str, Any], body: CorrectionSubmitBody, new_text: str, new_unit: str) -> str:
    payload = {
        "reading_code": norm_text(body.reading_code),
        "device": target["device"],
        "period": target["period"],
        "new_value": new_text,
        "new_unit": new_unit,
        "submitter": norm_text(body.submitter),
        "reason": norm_text(body.reason),
    }
    return hashlib.sha1(compact_json(payload).encode("utf-8")).hexdigest()[:20]


def submit_correction(body: CorrectionSubmitBody | dict[str, Any]) -> dict[str, Any]:
    if isinstance(body, dict):
        body = CorrectionSubmitBody.model_validate(body)
    target = resolve_target(
        body.reading_code, body.device_id, body.period, body.old_value, body.old_unit
    )
    new_text, new_num = value_pair(body.new_value)
    if not new_text:
        raise HTTPException(status_code=422, detail="复测新值不能为空")
    new_unit = norm_text(body.new_unit) or norm_text(target["old_unit"])
    request_key = norm_text(body.request_key) or f"REQ-{uuid.uuid4().hex[:12].upper()}"
    identity = identity_key(target["device"], target["period"])
    content_hash = _content_hash(target, body, new_text, new_unit)
    ts = now_ts()

    with database() as conn:
        existing = conn.execute(
            "SELECT * FROM corrections WHERE request_key=?", (request_key,)
        ).fetchone()
        if existing is not None:
            if existing["payload_hash"] != content_hash:
                raise HTTPException(
                    status_code=409,
                    detail=(
                        f"更正申请编号 {request_key} 已用于另一条更正申请；"
                        "同一申请编号重复提交必须内容一致，冲突请使用新的申请编号。"
                    ),
                )
            return correction_public(conn, dict(existing), replayed=True)

        # 确保原值 v1 版本存在（选定时通常已建立；这里兜底，保留旧值/旧单位/凭证）。
        baseline = conn.execute(
            "SELECT * FROM value_versions WHERE identity_key=? ORDER BY version_no LIMIT 1",
            (identity,),
        ).fetchone()
        if baseline is None:
            baseline_receipt = f"READ-RCPT-{uuid.uuid4().hex[:10].upper()}"
            old_text, old_num = value_pair(target["old_value"])
            conn.execute(
                "INSERT INTO value_versions(identity_key, reading_code, version_no, "
                "value_text, value_num, unit, origin, correction_id, receipt_no, note, created_at) "
                "VALUES (?,?,1,?,?,?,'原始登记',NULL,?,'采集原始登记（更正前原值）',?)",
                (identity, norm_text(body.reading_code), old_text, old_num,
                 norm_text(target["old_unit"]), baseline_receipt, ts),
            )

        next_version = conn.execute(
            "SELECT COALESCE(MAX(version_no), 0) + 1 AS v FROM value_versions WHERE identity_key=?",
            (identity,),
        ).fetchone()["v"]
        correction_no = f"CR-{uuid.uuid4().hex[:10].upper()}"
        receipt_no = f"CORR-RCPT-{uuid.uuid4().hex[:12].upper()}"
        old_text = norm_text(target["old_value"])
        old_unit = norm_text(target["old_unit"])

        cursor = conn.execute(
            "INSERT INTO corrections(request_key, correction_no, reading_code, device_id, "
            "period, identity_key, old_value, old_unit, new_value, new_value_num, new_unit, "
            "version_no, receipt_no, submitter, reason, payload_hash, status, created_at) "
            "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,'有效',?) "
            "ON CONFLICT(request_key) DO NOTHING RETURNING id",
            (request_key, correction_no, norm_text(body.reading_code),
             norm_text(target["device"]), norm_text(target["period"]), identity,
             old_text, old_unit, new_text, new_num, new_unit, next_version,
             receipt_no, norm_text(body.submitter), norm_text(body.reason),
             content_hash, ts),
        )
        inserted = cursor.fetchone()
        if inserted is None:
            # 并发的同一申请提交已抢先写入：按幂等重放处理。
            existing = conn.execute(
                "SELECT * FROM corrections WHERE request_key=?", (request_key,)
            ).fetchone()
            if existing["payload_hash"] != content_hash:
                raise HTTPException(status_code=409, detail=f"更正申请编号 {request_key} 内容冲突")
            return correction_public(conn, dict(existing), replayed=True)
        correction_id = inserted["id"]

        conn.execute(
            "INSERT INTO value_versions(identity_key, reading_code, version_no, value_text, "
            "value_num, unit, origin, correction_id, receipt_no, note, created_at) "
            "VALUES (?,?,?,?,?,?,'复测更正',?,?,?,?)",
            (identity, norm_text(body.reading_code), next_version, new_text, new_num,
             new_unit, correction_id, receipt_no,
             norm_text(body.reason) or "采集员提交复测更正", ts),
        )
        rec = conn.execute("SELECT * FROM corrections WHERE id=?", (correction_id,)).fetchone()
        view = correction_public(conn, dict(rec), replayed=False)

    # 台账当前值镜像由调用边界（专用端点 / 通用更正服务）在工作流事务之外执行；
    # 若本函数运行在通用资源动作的 store.edit 事务内，调用方会直接改写入参记录。
    return view


def sync_reading_to_workbench(view: dict[str, Any]) -> None:
    """把读数台账行的当前值推进到最新有效版本，并在该行保留版本历史。"""
    code = view["读数编号"]
    device = view["传感器编号"]
    period = view["采样时段"]
    new_value = view["新值"]
    new_unit = view["新单位"] or view["原单位"]
    version_no = view["新值版本"]
    correction_no = view["更正编号"]
    receipt_no = view["更正回执"]
    old_value = view["原值"]
    old_unit = view["原单位"]

    def mutate(rows: list[dict[str, Any]]) -> bool:
        target_row = None
        for row in rows:
            if norm_text(row.get("登记编号")) != norm_text(code):
                continue
            if device and norm_text(row.get("传感器编号")) not in ("", device):
                continue
            if period and norm_text(row.get("采集时刻")) not in ("", period):
                continue
            target_row = row
            break
        if target_row is None:
            return False
        history = target_row.get("版本历史")
        if not isinstance(history, list):
            history = []
        if not any(isinstance(item, dict) and item.get("版本号") == 1 for item in history):
            history.append({
                "版本号": 1,
                "值": old_value or norm_text(target_row.get("数值")),
                "单位": old_unit or norm_text(target_row.get("单位")),
                "来源": "原始登记",
                "凭证": "READ-RCPT-原始",
            })
        if not any(isinstance(item, dict) and item.get("版本号") == version_no for item in history):
            history.append({
                "版本号": version_no,
                "值": new_value,
                "单位": new_unit,
                "来源": "复测更正",
                "更正编号": correction_no,
                "更正回执": receipt_no,
                "时刻": view["提交时刻"],
            })
        target_row["版本历史"] = history
        target_row["数值"] = new_value
        target_row["单位"] = new_unit
        target_row["生效版本"] = f"v{version_no}（{correction_no}）"
        target_row["当前有效版本"] = version_no
        target_row["最新更正回执"] = receipt_no
        return True

    try:
        wb_update_rows("raw_reading", mutate)
    except sqlite3.Error as exc:  # pragma: no cover
        logger.warning("镜像读数当前值失败：%s", exc)


# ---------------------------------------------------------------------------
# 核心用例：批次选入读数
# ---------------------------------------------------------------------------

def _items_from_body(body: SelectBody) -> list[dict[str, Any]]:
    items: list[dict[str, Any]] = []
    if body.readings:
        for raw in body.readings:
            if isinstance(raw, str):
                items.append({"reading_code": raw})
            elif isinstance(raw, dict):
                item = SelectItemBody.model_validate(raw)
                items.append(item.model_dump(exclude_none=True))
            else:
                raise HTTPException(status_code=422, detail="readings 列表项必须是读数编号字符串或对象")
    if body.reading_code:
        items.append({
            "reading_code": body.reading_code,
            "device_id": body.device_id,
            "period": body.period,
            "value": body.value,
            "unit": body.unit,
        })
    if not items:
        raise HTTPException(status_code=422, detail="请提供读数编号（reading_code）或读数列表（readings）")
    return items


def select_reading(batch_code: str, item: dict[str, Any] | SelectItemBody) -> dict[str, Any]:
    code = norm_text(batch_code)
    if not code:
        raise HTTPException(status_code=422, detail="批次编号不能为空")
    if isinstance(item, SelectItemBody):
        item = item.model_dump(exclude_none=True)
    target = resolve_target(
        item.get("reading_code"),
        item.get("device_id"),
        item.get("period"),
        item.get("value"),
        item.get("unit"),
    )
    identity = identity_key(target["device"], target["period"])
    ts = now_ts()
    with database() as conn:
        if conn.execute(
            "SELECT 1 FROM submissions WHERE batch_code=?", (code,)
        ).fetchone():
            raise HTTPException(
                status_code=409,
                detail=f"批次 {code} 已送审锁定，不能再选入读数或重写确认依据。",
            )
        conn.execute(
            "INSERT INTO batches(batch_code, batch_id, status, latest_receipt_no, created_at, updated_at) "
            "VALUES (?, NULL, '草稿', '', ?, ?) ON CONFLICT(batch_code) DO UPDATE SET updated_at=excluded.updated_at",
            (code, ts, ts),
        )
        baseline = conn.execute(
            "SELECT * FROM value_versions WHERE identity_key=? ORDER BY version_no LIMIT 1",
            (identity,),
        ).fetchone()
        if baseline is None:
            old_text, old_num = value_pair(target["old_value"])
            receipt = f"READ-RCPT-{uuid.uuid4().hex[:10].upper()}"
            conn.execute(
                "INSERT INTO value_versions(identity_key, reading_code, version_no, value_text, value_num, "
                "unit, origin, correction_id, receipt_no, note, created_at) "
                "VALUES (?,?,1,?,?,?,'原始登记',NULL,?,'选入时登记基线',?)",
                (identity, norm_text(item.get("reading_code")), old_text, old_num,
                 norm_text(target["old_unit"]), receipt, ts),
            )
        latest = conn.execute(
            "SELECT * FROM value_versions WHERE identity_key=? ORDER BY version_no DESC LIMIT 1",
            (identity,),
        ).fetchone()
        existing = conn.execute(
            "SELECT * FROM selections WHERE batch_code=? AND reading_code=?",
            (code, norm_text(item.get("reading_code"))),
        ).fetchone()
        if existing is not None:
            if item.get("refresh"):
                conn.execute(
                    "UPDATE selections SET device_id=?, period=?, identity_key=?, "
                    "pinned_value_text=?, pinned_value_unit=COALESCE(NULLIF(?, ''), pinned_unit), "
                    "pinned_unit=?, pinned_version_no=?, updated_at=? WHERE id=?",
                    (target["device"], target["period"], identity, latest["value_text"],
                     norm_text(item.get("unit")), latest["unit"], latest["version_no"], ts, existing["id"]),
                )
                row = conn.execute("SELECT * FROM selections WHERE id=?", (existing["id"],)).fetchone()
                return selection_view(conn, row)
            return selection_view(conn, existing)

        cursor = conn.execute(
            "INSERT INTO selections(batch_code, reading_code, device_id, period, identity_key, "
            "first_value_text, first_unit, first_version_no, pinned_value_text, pinned_unit, "
            "pinned_version_no, selected_at, updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (code, norm_text(item.get("reading_code")), target["device"], target["period"], identity,
             latest["value_text"], latest["unit"], latest["version_no"],
             latest["value_text"], latest["unit"], latest["version_no"], ts, ts),
        )
        row = conn.execute("SELECT * FROM selections WHERE id=?", (cursor.lastrowid,)).fetchone()
        return selection_view(conn, row)


def list_selection_views(conn: sqlite3.Connection, batch_code: str) -> list[dict[str, Any]]:
    rows = conn.execute(
        "SELECT * FROM selections WHERE batch_code=? ORDER BY id", (batch_code,)
    ).fetchall()
    return [selection_view(conn, row) for row in rows]


def sync_batch_selections_to_workbench(batch_code: str) -> None:
    """把结构化已选读数镜像到 agg_batch 台账行的 ``已选读数`` 字段。"""
    with database() as conn:
        selections = list_selection_views(conn, batch_code)

    def mutate(rows: list[dict[str, Any]]) -> bool:
        target_row = next(
            (r for r in rows if norm_text(r.get("登记编号")) == batch_code
             or norm_text(r.get("id")) == batch_code),
            None,
        )
        if target_row is None:
            return False
        target_row["已选读数"] = [
            {
                "读数编号": s["读数编号"],
                "传感器编号": s["传感器编号"],
                "采样时段": s["采样时段"],
                "绑定版本": s["绑定版本"],
                "绑定用值": s["绑定用值"],
                "单位": s["绑定单位"],
                "存在更新更正": s["存在更新更正"],
            }
            for s in selections
        ]
        return True

    try:
        wb_update_rows("agg_batch", mutate)
    except sqlite3.Error as exc:  # pragma: no cover
        logger.warning("镜像批次选读数失败：%s", exc)


def parse_reading_refs(raw: Any) -> list[dict[str, Any]]:
    """把批次 ``采读数`` 字段解析为读数引用列表，兼容字符串/逗号列表/JSON/对象。"""
    if raw is None or raw == "":
        return []
    if isinstance(raw, dict):
        return [_flatten_aliases(raw, _SELECT_ALIASES)]
    if isinstance(raw, list):
        refs: list[dict[str, Any]] = []
        for item in raw:
            if isinstance(item, dict):
                refs.append(_flatten_aliases(item, _SELECT_ALIASES))
            elif item is not None and str(item).strip():
                refs.append({"reading_code": str(item).strip()})
        return refs
    text = str(raw).strip()
    if text[:1] in ("[", "{"):
        try:
            parsed = json.loads(text)
            return parse_reading_refs(parsed)
        except json.JSONDecodeError:
            pass
    tokens = [token.strip() for token in re.split(r"[,，、;；\n]+", text) if token.strip()]
    return [{"reading_code": token} for token in tokens]


def ensure_selections_from_workbench(batch_code: str) -> int:
    """若工作流库中尚无选择，则从 agg_batch 台账行的 采读数/已选读数 惰性导入。

    使只通过通用登记接口把 ``采读数`` 写成 R81 的批次也能直接归集确认；
    导入是幂等的（同批次同读数唯一）。必须在打开工作流写事务之前调用。
    """
    code = norm_text(batch_code)
    row = next(
        (r for r in wb_read_rows("agg_batch")
         if norm_text(r.get("登记编号")) == code or norm_text(r.get("id")) == code),
        None,
    )
    if row is None:
        return 0
    structured = row.get("已选读数")
    if isinstance(structured, list) and structured:
        refs = [
            _flatten_aliases(item, _SELECT_ALIASES) if isinstance(item, dict)
            else {"reading_code": str(item)}
            for item in structured
        ]
    else:
        refs = parse_reading_refs(row.get("采读数"))
    imported = 0
    for ref in refs:
        if not norm_text(ref.get("reading_code") or ref.get("读数编号")):
            continue
        try:
            select_reading(code, ref)
            imported += 1
        except HTTPException as exc:
            # 身份歧义或台账缺失时保留显式选择路径，不在此阻断确认主流程。
            logger.info("批次 %s 惰性导入读数引用 %s 失败：%s", code, ref, exc.detail)
    return imported


# ---------------------------------------------------------------------------
# 核心用例：归集确认（竞争裁决）与回执
# ---------------------------------------------------------------------------

DECISION_LABEL = {
    "confirmed_original": "以原值确认",
    "confirmed_corrected": "以复测新值确认",
    "blocked_correction": "未能确认，需按新值重办",
}


def evaluate_batch(conn: sqlite3.Connection, batch_code: str) -> tuple[list[dict[str, Any]], list[dict[str, Any]], bool, bool]:
    selections = conn.execute(
        "SELECT * FROM selections WHERE batch_code=? ORDER BY id", (batch_code,)
    ).fetchall()
    checks: list[dict[str, Any]] = []
    used: list[dict[str, Any]] = []
    stale = False
    corrected_basis = False
    for sel in selections:
        latest = conn.execute(
            "SELECT * FROM value_versions WHERE identity_key=? ORDER BY version_no DESC LIMIT 1",
            (sel["identity_key"],),
        ).fetchone()
        pinned = conn.execute(
            "SELECT * FROM value_versions WHERE identity_key=? AND version_no=?",
            (sel["identity_key"], sel["pinned_version_no"]),
        ).fetchone()
        effective = None
        if latest is not None and latest["origin"] == "复测更正" and latest["correction_id"]:
            crow = conn.execute(
                "SELECT * FROM corrections WHERE id=?", (latest["correction_id"],)
            ).fetchone()
            if crow is not None and crow["status"] == "有效":
                effective = correction_public(conn, dict(crow))
        is_stale = latest is not None and latest["version_no"] > sel["pinned_version_no"]
        stale = stale or is_stale
        if pinned is not None and pinned["origin"] == "复测更正":
            corrected_basis = True
        used.append({
            "读数编号": sel["reading_code"],
            "reading_code": sel["reading_code"],
            "传感器编号": sel["device_id"],
            "device_id": sel["device_id"],
            "采样时段": sel["period"],
            "period": sel["period"],
            "用值": sel["pinned_value_text"],
            "value": sel["pinned_value_text"],
            "数值": value_pair(sel["pinned_value_text"])[1],
            "value_num": value_pair(sel["pinned_value_text"])[1],
            "单位": sel["pinned_unit"],
            "unit": sel["pinned_unit"],
            "值版本": sel["pinned_version_no"],
            "version_no": sel["pinned_version_no"],
            "版本凭证": pinned["receipt_no"] if pinned else "",
            "receipt_no": pinned["receipt_no"] if pinned else "",
        })
        checks.append({
            "读数编号": sel["reading_code"],
            "reading_code": sel["reading_code"],
            "传感器编号": sel["device_id"],
            "device_id": sel["device_id"],
            "采样时段": sel["period"],
            "period": sel["period"],
            "绑定版本": sel["pinned_version_no"],
            "pinned_version_no": sel["pinned_version_no"],
            "绑定用值": sel["pinned_value_text"],
            "pinned_value": sel["pinned_value_text"],
            "绑定单位": sel["pinned_unit"],
            "当前最新版本": latest["version_no"] if latest else sel["pinned_version_no"],
            "latest_version_no": latest["version_no"] if latest else sel["pinned_version_no"],
            "当前有效值": latest["value_text"] if latest else sel["pinned_value_text"],
            "latest_value": latest["value_text"] if latest else sel["pinned_value_text"],
            "更正凭据已核对": True,
            "credential_verified": True,
            "存在未绑定的有效更正": bool(is_stale),
            "needs_redo": bool(is_stale),
            "effective_correction": effective,
        })
    return checks, used, stale, corrected_basis


def check_credentials(batch_code: str) -> dict[str, Any]:
    code = norm_text(batch_code)
    ensure_selections_from_workbench(code)
    with database() as conn:
        if conn.execute("SELECT 1 FROM batches WHERE batch_code=?", (code,)).fetchone() is None:
            # 允许直接按选读数记录核对（批次可能尚未登记 batches 行）。
            if not conn.execute(
                "SELECT 1 FROM selections WHERE batch_code=? LIMIT 1", (code,)
            ).fetchone():
                raise HTTPException(status_code=404, detail=f"批次 {code} 不存在或尚未选入读数")
        checks, used, stale, _ = evaluate_batch(conn, code)
        return {
            "批次编号": code,
            "batch_code": code,
            "全部凭据已核对": True,
            "credential_checked": True,
            "存在需重办更正": bool(stale),
            "needs_redo": bool(stale),
            "更正凭据核对": checks,
            "checks": checks,
            "message": (
                f"批次 {code} 已核对 {len(checks)} 条已核读数的更正凭据；"
                + ("存在绑定旧版本的有效更正，归集确认将被拦截并需按新值重办。" if stale
                   else "所选版本与最新有效版本一致，可按当前依据归集确认。")
            ),
        }


def confirm_batch(batch_code: str, actor: str | None = None) -> dict[str, Any]:
    code = norm_text(batch_code)
    actor = norm_text(actor)
    ensure_selections_from_workbench(code)
    ts = now_ts()
    with database() as conn:
        submission = conn.execute(
            "SELECT * FROM submissions WHERE batch_code=?", (code,)
        ).fetchone()
        if submission is not None:
            raise HTTPException(
                status_code=409,
                detail=(
                    f"批次 {code} 已送审，送审回执 {submission['receipt_no']} 的依据已冻结；"
                    "已送审的批次不能被更正重写，也不能再次确认。新值请通过下一版批次办理。"
                ),
            )
        selections = conn.execute(
            "SELECT * FROM selections WHERE batch_code=? ORDER BY id", (code,)
        ).fetchall()
        if not selections:
            raise HTTPException(
                status_code=409,
                detail=f"批次 {code} 尚未选入任何读数，无法归集确认（请先选择 R81 等读数）。",
            )
        attempt = conn.execute(
            "SELECT COALESCE(MAX(attempt), 0) + 1 AS a FROM receipts WHERE batch_code=?",
            (code,),
        ).fetchone()["a"]
        checks, used, stale, corrected_basis = evaluate_batch(conn, code)

        if stale:
            decision = "blocked_correction"
            ok = 0
            parts = []
            for check in checks:
                corr = check.get("effective_correction")
                if check["存在未绑定的有效更正"] and corr:
                    parts.append(
                        f"读数 {check['读数编号']}（设备 {check['传感器编号']}、时段 {check['采样时段']}）"
                        f"仍绑定原值 {check['绑定用值']}{check['绑定单位'] or ''}（v{check['绑定版本']}），"
                        f"但存在有效复测更正 {corr['更正编号']}：新值 {corr['新值']}"
                        f"{corr['新单位'] or ''}（v{corr['新值版本']}，更正回执 {corr['更正回执']}，"
                        f"申请编号 {corr['更正申请编号']}）"
                    )
            message = (
                f"批次 {code} 第 {attempt} 次归集确认未能通过："
                + "；".join(parts)
                + "。为保证回执与送审依据一致，本次不按旧值出确认结论；"
                "请分析员按复测新值重办该批（POST /api/batches/%s/redo），"
                "或创建下一版批次（POST /api/batches/%s/next-version）后使用新值确认。" % (code, code)
            )
        elif corrected_basis:
            decision = "confirmed_corrected"
            ok = 1
            summary = "、".join(
                f"{u['读数编号']}={u['用值']}{u['单位'] or ''}(v{u['值版本']})" for u in used
            )
            credentials = "；".join(
                f"{c['读数编号']} 凭据 {c['effective_correction']['更正回执']}"
                for c in checks if c.get("effective_correction")
            )
            message = (
                f"批次 {code} 第 {attempt} 次归集确认完成：已核对全部已核读数的更正凭据，"
                f"确认使用复测新值 {summary}。{credentials + '。' if credentials else ''}"
                "回执已冻结本次用值，送审结果将与本回执完全一致。"
            )
        else:
            decision = "confirmed_original"
            ok = 1
            summary = "、".join(
                f"{u['读数编号']}={u['用值']}{u['单位'] or ''}(v{u['值版本']})" for u in used
            )
            message = (
                f"批次 {code} 第 {attempt} 次归集确认完成：已核对全部已核读数的更正凭据，"
                f"确认时无更新的有效更正覆盖所选版本，按原值确认 {summary}。"
                f"回执 {code}-RCPT-{attempt} 已冻结原值依据；此后到达的更正不会重写本批，"
                "新值自下一版批次起使用。"
            )

        receipt_no = f"{code}-RCPT-{attempt}"
        basis = {"used": used, "checks": checks}
        conn.execute(
            "INSERT INTO receipts(receipt_no, batch_code, attempt, decision, ok, basis_json, "
            "message, actor, created_at) VALUES (?,?,?,?,?,?,?,?,?)",
            (receipt_no, code, attempt, decision, ok,
             json.dumps(basis, ensure_ascii=False), message, actor, ts),
        )
        batch_status = "已确认" if ok else "确认未通过待重办"
        conn.execute(
            "INSERT INTO batches(batch_code, batch_id, status, latest_receipt_no, created_at, updated_at) "
            "VALUES (?, NULL, ?, ?, ?, ?) ON CONFLICT(batch_code) DO UPDATE SET "
            "status=excluded.status, latest_receipt_no=excluded.latest_receipt_no, updated_at=excluded.updated_at",
            (code, batch_status, receipt_no, ts, ts),
        )
        row = conn.execute("SELECT * FROM receipts WHERE receipt_no=?", (receipt_no,)).fetchone()
        return receipt_view(row)


def redo_batch(batch_code: str, actor: str | None = None) -> dict[str, Any]:
    """把批次各读数的选择绑定推进到最新有效版本，然后立即进行下一次确认。"""
    code = norm_text(batch_code)
    actor = norm_text(actor)
    ensure_selections_from_workbench(code)
    ts = now_ts()
    with database() as conn:
        submission = conn.execute(
            "SELECT * FROM submissions WHERE batch_code=?", (code,)
        ).fetchone()
        if submission is not None:
            raise HTTPException(
                status_code=409,
                detail=f"批次 {code} 已送审（回执 {submission['receipt_no']}），不能重办；请创建下一版批次。",
            )
        selections = conn.execute(
            "SELECT * FROM selections WHERE batch_code=? ORDER BY id", (code,)
        ).fetchall()
        if not selections:
            raise HTTPException(status_code=409, detail=f"批次 {code} 尚未选入读数，无可重办内容。")
        rebound = 0
        for sel in selections:
            latest = conn.execute(
                "SELECT * FROM value_versions WHERE identity_key=? ORDER BY version_no DESC LIMIT 1",
                (sel["identity_key"],),
            ).fetchone()
            if latest is None:
                continue
            if latest["version_no"] != sel["pinned_version_no"] or latest["value_text"] != sel["pinned_value_text"]:
                conn.execute(
                    "UPDATE selections SET pinned_value_text=?, pinned_unit=?, pinned_version_no=?, "
                    "updated_at=? WHERE id=?",
                    (latest["value_text"], latest["unit"], latest["version_no"], ts, sel["id"]),
                )
                rebound += 1
    receipt = confirm_batch(code, actor=actor)
    return {"ok": receipt["ok"], "rebound_count": rebound, "receipt": receipt,
            "message": f"已按最新有效版本重绑 {rebound} 条读数并完成第 {receipt['attempt']} 次确认。"}


def create_next_version(
    batch_code: str,
    new_batch_code: str | None = None,
    *,
    auto_confirm: bool = False,
    actor: str | None = None,
) -> dict[str, Any]:
    """创建使用最新值（含复测新值）的下一版批次；已送审历史批不受影响。"""
    code = norm_text(batch_code)
    with database() as conn:
        source = conn.execute("SELECT * FROM batches WHERE batch_code=?", (code,)).fetchone()
        selections = conn.execute(
            "SELECT * FROM selections WHERE batch_code=? ORDER BY id", (code,)
        ).fetchall()
        if not selections:
            raise HTTPException(status_code=404, detail=f"源批次 {code} 不存在或没有已选读数，无法创建下一版。")
        target_code = norm_text(new_batch_code)
        if not target_code:
            suffix = 2
            candidate = f"{code}-V2"
            while conn.execute(
                "SELECT 1 FROM batches WHERE batch_code=?", (candidate,)
            ).fetchone() or conn.execute(
                "SELECT 1 FROM submissions WHERE batch_code=?", (candidate,)
            ).fetchone():
                suffix += 1
                candidate = f"{code}-V{suffix}"
            target_code = candidate
        existing = conn.execute("SELECT * FROM batches WHERE batch_code=?", (target_code,)).fetchone()
        replayed = existing is not None
        ts = now_ts()
        if existing is None:
            conn.execute(
                "INSERT INTO batches(batch_code, batch_id, status, latest_receipt_no, created_at, updated_at) "
                "VALUES (?, ?, '草稿', '', ?, ?)",
                (target_code, source["batch_id"] if source else None, ts, ts),
            )
            for sel in selections:
                latest = conn.execute(
                    "SELECT * FROM value_versions WHERE identity_key=? ORDER BY version_no DESC LIMIT 1",
                    (sel["identity_key"],),
                ).fetchone()
                version = latest or conn.execute(
                    "SELECT * FROM value_versions WHERE identity_key=? AND version_no=?",
                    (sel["identity_key"], sel["pinned_version_no"]),
                ).fetchone()
                conn.execute(
                    "INSERT INTO selections(batch_code, reading_code, device_id, period, identity_key, "
                    "first_value_text, first_unit, first_version_no, pinned_value_text, pinned_unit, "
                    "pinned_version_no, selected_at, updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (target_code, sel["reading_code"], sel["device_id"], sel["period"],
                     sel["identity_key"], version["value_text"], version["unit"], version["version_no"],
                     version["value_text"], version["unit"], version["version_no"], ts, ts),
                )
        view = get_batch_view_conn(conn, target_code)
    receipt = None
    if auto_confirm:
        receipt = confirm_batch(target_code, actor=actor)
        view = get_batch_view(target_code)
    view["replayed"] = replayed
    view["source_batch"] = code
    view["message"] = (
        f"下一版批次 {target_code} 已按各读数最新有效版本（含复测新值）选入；"
        f"原批次 {code} 的回执与送审依据保持不变。"
        + ("已自动完成归集确认。" if receipt else "可调用确认接口办理归集确认。")
    )
    if receipt is not None:
        view["receipt"] = receipt
    # 台账镜像由调用边界在事务外执行（通用批次动作路径直接改写入参记录）。
    return view


# ---------------------------------------------------------------------------
# 送审：依据只能取自确认回执冻结内容
# ---------------------------------------------------------------------------

def submit_review(batch_code: str, actor: str | None = None) -> dict[str, Any]:
    code = norm_text(batch_code)
    actor = norm_text(actor)
    ts = now_ts()
    with database() as conn:
        existing = conn.execute(
            "SELECT * FROM submissions WHERE batch_code=?", (code,)
        ).fetchone()
        if existing is not None:
            view = submission_view(existing)
            view["replayed"] = True
            return view
        receipt = conn.execute(
            "SELECT * FROM receipts WHERE batch_code=? ORDER BY attempt DESC LIMIT 1", (code,)
        ).fetchone()
        if receipt is None:
            raise HTTPException(status_code=409, detail=f"批次 {code} 尚无归集确认回执，不能送审。")
        if receipt["decision"] == "blocked_correction":
            raise HTTPException(
                status_code=409,
                detail=(
                    f"批次 {code} 最近一次确认回执 {receipt['receipt_no']} 的结论是"
                    "「未能确认：存在有效更正，需按新值重办」；"
                    "必须先按值 6 重办并取得以新值确认的回执后才能送审，"
                    "禁止出现回执未确认而送审按新值/旧值的竞争不一致。"
                ),
            )
        basis = json.loads(receipt["basis_json"])
        result = {
            "送审编号": f"REVIEW-{code}-{receipt['attempt']}",
            "review_no": f"REVIEW-{code}-{receipt['attempt']}",
            "批次编号": code,
            "batch_code": code,
            "确认回执": receipt["receipt_no"],
            "receipt_no": receipt["receipt_no"],
            "确认决定": receipt["decision"],
            "decision": receipt["decision"],
            "送审用值": basis.get("used", []),
            "readings": basis.get("used", []),
            "更正凭据核对": basis.get("checks", []),
            "correction_checks": basis.get("checks", []),
            "送审人": actor,
            "submitter": actor,
            "送审时刻": iso_time(ts),
            "submitted_at": ts,
            "状态": "已送审",
            "status": "已送审",
        }
        conn.execute(
            "INSERT INTO submissions(batch_code, receipt_no, result_json, created_at) VALUES (?,?,?,?)",
            (code, receipt["receipt_no"], compact_json(result), ts),
        )
        conn.execute(
            "UPDATE batches SET status='已送审', updated_at=? WHERE batch_code=?", (ts, code)
        )
        row = conn.execute(
            "SELECT * FROM submissions WHERE batch_code=?", (code,)
        ).fetchone()
        view = submission_view(row)
        view["replayed"] = False
        return view


# ---------------------------------------------------------------------------
# 查询
# ---------------------------------------------------------------------------

def get_batch_view_conn(conn: sqlite3.Connection, code: str) -> dict[str, Any]:
    batch = conn.execute("SELECT * FROM batches WHERE batch_code=?", (code,)).fetchone()
    selections = list_selection_views(conn, code)
    receipts = [
        receipt_view(r)
        for r in conn.execute(
            "SELECT * FROM receipts WHERE batch_code=? ORDER BY attempt", (code,)
        ).fetchall()
    ]
    submission_row = conn.execute(
        "SELECT * FROM submissions WHERE batch_code=?", (code,)
    ).fetchone()
    submission = submission_view(submission_row) if submission_row else None
    alerts = [
        {
            "读数编号": s["读数编号"],
            "传感器编号": s["传感器编号"],
            "采样时段": s["采样时段"],
            "绑定用值": s["绑定用值"],
            "当前有效值": s["当前有效值"],
            "更正回执": (s.get("effective_correction") or {}).get("更正回执"),
            "needs_redo": s["存在更新更正"],
        }
        for s in selections if s["存在更新更正"]
    ]
    if submission:
        hint = "批次已送审并锁定；更正不重写本批，新值从下一版批次开始使用。"
    elif any(r["decision"] == "blocked_correction" for r in receipts):
        hint = "最近确认未通过：请调用 /redo 按最新更正值重办后重新确认。"
    elif receipts and receipts[-1]["decision"] == "confirmed_original":
        hint = "本批已按原值回执确认（历史批）；如需新值，请创建下一版批次。"
    elif alerts:
        hint = "存在有效更正尚未绑定；首次确认将拦截，请先重办或在选择时绑定新版本。"
    elif receipts and receipts[-1]["decision"] == "confirmed_corrected":
        hint = "本批已按新值确认，可送审。"
    else:
        hint = "已选读数；可执行归集确认，确认时会核对更正凭据。"
    return {
        "批次编号": code,
        "batch_code": code,
        "批次行id": batch["batch_id"] if batch else None,
        "batch_id": batch["batch_id"] if batch else None,
        "工作流状态": batch["status"] if batch else ("已选读数" if selections else "不存在"),
        "status": batch["status"] if batch else ("已选读数" if selections else "不存在"),
        "已选读数": selections,
        "selections": selections,
        "回执列表": receipts,
        "receipts": receipts,
        "最新回执": receipts[-1] if receipts else None,
        "latest_receipt": receipts[-1] if receipts else None,
        "送审结果": submission,
        "submission": submission,
        "更正预警": alerts,
        "correction_alerts": alerts,
        "下一版提示": hint,
        "next_version_hint": hint,
    }


def get_batch_view(batch_code: str) -> dict[str, Any]:
    code = norm_text(batch_code)
    ensure_selections_from_workbench(code)
    with database() as conn:
        if conn.execute(
            "SELECT 1 FROM batches WHERE batch_code=? UNION ALL SELECT 1 FROM selections WHERE batch_code=? LIMIT 1",
            (code, code),
        ).fetchone() is None:
            raise HTTPException(status_code=404, detail=f"批次 {code} 不存在")
        return get_batch_view_conn(conn, code)


def list_batch_views() -> list[dict[str, Any]]:
    with database() as conn:
        codes = [r["batch_code"] for r in conn.execute(
            "SELECT DISTINCT batch_code FROM batches ORDER BY rowid"
        ).fetchall()]
        codes += [r["batch_code"] for r in conn.execute(
            "SELECT DISTINCT batch_code FROM selections ORDER BY batch_code"
        ).fetchall()]
        seen = []
        for code in codes:
            if code not in seen:
                seen.append(code)
        return [get_batch_view_conn(conn, code) for code in seen]


def list_corrections() -> list[dict[str, Any]]:
    with database() as conn:
        rows = conn.execute("SELECT * FROM corrections ORDER BY id DESC").fetchall()
        return [correction_public(conn, dict(r)) for r in rows]


def get_correction_by_ref(ref: str) -> dict[str, Any]:
    key = norm_text(ref)
    if not key:
        raise HTTPException(status_code=404, detail="更正不存在")
    with database() as conn:
        row = None
        if key.isdigit():
            row = conn.execute("SELECT * FROM corrections WHERE id=?", (int(key),)).fetchone()
        if row is None:
            row = conn.execute(
                "SELECT * FROM corrections WHERE correction_no=? OR request_key=? OR receipt_no=?",
                (key, key, key),
            ).fetchone()
        if row is None:
            raise HTTPException(status_code=404, detail=f"更正申请 {ref} 不存在")
        return correction_public(conn, dict(row))


def reading_versions(reading_ref: str, device_id: str | None = None, period: str | None = None) -> dict[str, Any]:
    code = norm_text(reading_ref)
    candidates = reading_candidates(code)
    identities: list[dict[str, str]] = []
    seen = set()
    for row in candidates:
        ident = identity_key(row.get("传感器编号"), row.get("采集时刻"))
        if ident not in seen:
            seen.add(ident)
            identities.append({
                "device": norm_text(row.get("传感器编号")),
                "period": norm_text(row.get("采集时刻")),
                "identity_key": ident,
            })
    # 台账里没有时，也允许直接用查询参数指定身份。
    explicit = identity_key(device_id or "", period or "")
    if (device_id or period) and explicit not in seen:
        identities.append({"device": norm_text(device_id), "period": norm_text(period), "identity_key": explicit})

    if device_id or period:
        wanted = identity_key(device_id or "", period or "")
        chosen = [i for i in identities if i["identity_key"] == wanted]
        if not chosen:
            raise HTTPException(
                status_code=404,
                detail=f"读数 {code} 在设备 {device_id} / 时段 {period} 下没有版本记录",
            )
        target_identity = wanted
    elif len(identities) == 1:
        target_identity = identities[0]["identity_key"]
    elif len(identities) > 1:
        raise HTTPException(
            status_code=409,
            detail=(
                f"读数编号 {code} 对应多个设备/时段身份：{identities}；"
                "请通过 device_id 与 period 查询指定身份的版本，同号不同设备互不共享。"
            ),
        )
    else:
        raise HTTPException(status_code=404, detail=f"读数 {code} 没有任何值版本记录")

    identity_meta = next(
        (i for i in identities if i["identity_key"] == target_identity),
        {"device": norm_text(device_id), "period": norm_text(period), "identity_key": target_identity},
    )
    with database() as conn:
        rows = conn.execute(
            "SELECT * FROM value_versions WHERE identity_key=? ORDER BY version_no",
            (target_identity,),
        ).fetchall()
        if not rows:
            raise HTTPException(status_code=404, detail=f"读数 {code}（{target_identity}）没有值版本记录")
        versions = [version_view(r) for r in rows]
        latest = versions[-1]
        return {
            "读数编号": code,
            "reading_code": code,
            "传感器编号": identity_meta["device"],
            "device_id": identity_meta["device"],
            "采样时段": identity_meta["period"],
            "period": identity_meta["period"],
            "identity_key": target_identity,
            "版本历史": versions,
            "versions": versions,
            "原值": versions[0]["值"],
            "old_value": versions[0]["value"],
            "原单位": versions[0]["单位"],
            "old_unit": versions[0]["unit"],
            "当前值": latest["值"],
            "current_value": latest["value"],
            "当前单位": latest["单位"],
            "current_unit": latest["unit"],
            "当前版本": latest["版本号"],
            "current_version_no": latest["version_no"],
        }


def get_receipt(batch_code: str, receipt_no: str) -> dict[str, Any]:
    code = norm_text(batch_code)
    with database() as conn:
        row = conn.execute(
            "SELECT * FROM receipts WHERE batch_code=? AND receipt_no=?", (code, norm_text(receipt_no))
        ).fetchone()
        if row is None:
            raise HTTPException(status_code=404, detail=f"回执 {receipt_no} 不存在于批次 {code}")
        return receipt_view(row)


def sync_batch_receipt_to_workbench(batch_code: str) -> None:
    """送审后把批次状态镜像到台账行（确认回执的镜像由服务动作/确认端点另行写入）。"""
    view = get_batch_view(batch_code)

    def mutate(rows: list[dict[str, Any]]) -> bool:
        target_row = next(
            (r for r in rows if norm_text(r.get("登记编号")) == batch_code
             or norm_text(r.get("id")) == batch_code),
            None,
        )
        if target_row is None:
            return False
        if view.get("latest_receipt"):
            receipt = view["latest_receipt"]
            target_row["确认回执"] = receipt
            target_row["回执编号"] = receipt["receipt_no"]
            target_row["确认决定"] = receipt["decision"]
            if receipt["ok"]:
                target_row["status"] = "已确认"
                target_row["pending"] = False
                target_row["abnormal"] = False
            else:
                target_row["status"] = "待确认"
                target_row["pending"] = True
                target_row["abnormal"] = True
        if view.get("submission"):
            sub = view["submission"]
            target_row["status"] = "已送审"
            target_row["pending"] = False
            target_row["abnormal"] = False
            target_row["批次状态"] = "已送审"
            target_row["送审回执"] = sub["receipt_no"]
            target_row["送审结果"] = sub["review_result"]
        return True

    try:
        wb_update_rows("agg_batch", mutate)
    except sqlite3.Error as exc:  # pragma: no cover
        logger.warning("镜像批次回执失败：%s", exc)


# ---------------------------------------------------------------------------
# FastAPI 路由：复测更正
# ---------------------------------------------------------------------------

@router.post("/api/corrections", summary="提交复测更正（按申请编号幂等，保留原值版本）")
@router.post("/api/reading-corrections", summary="提交复测更正（别名路径）")
def create_correction(body: CorrectionSubmitBody) -> dict[str, Any]:
    view = submit_correction(body)
    sync_reading_to_workbench(view)
    return view


@router.get("/api/corrections", summary="查询复测更正申请列表")
@router.get("/api/reading-corrections", summary="查询复测更正申请列表（别名路径）")
def list_corrections_endpoint(
    reading_code: str | None = None,
    request_key: str | None = None,
    status: str | None = None,
) -> dict[str, Any]:
    rows = list_corrections()
    if reading_code:
        rows = [r for r in rows if r["读数编号"] == reading_code or r["reading_code"] == reading_code]
    if request_key:
        rows = [r for r in rows if r["更正申请编号"] == request_key or r["request_key"] == request_key]
    if status:
        rows = [r for r in rows if r["状态"] == status or r["status"] == status]
    return {"items": rows, "total": len(rows)}


@router.get("/api/corrections/{ref}", summary="取回一条更正：旧值/旧单位/更正回执与版本历史")
@router.get("/api/reading-corrections/{ref}", summary="取回一条更正（别名路径）")
def get_correction_endpoint(ref: str) -> dict[str, Any]:
    return get_correction_by_ref(ref)


@router.get("/api/readings/{reading_ref}/versions", summary="按同一设备+采样时段取读数的值版本历史（旧值、单位、回执）")
def reading_versions_endpoint(
    reading_ref: str,
    device_id: str | None = None,
    period: str | None = None,
) -> dict[str, Any]:
    return reading_versions(reading_ref, device_id, period)


@router.post("/api/readings", summary="登记采集读数（专用入口，字段别名与 /api/intake/raw_reading 一致）")
def register_reading(body: dict[str, Any]) -> dict[str, Any]:
    from app.services.raw_reading import RawReadingService

    values = _flatten_aliases(body, _CORRECTION_ALIASES)
    # 读数登记使用台账字段名。
    mapped = {
        "传感器编号": values.get("传感器编号") or values.get("device_id"),
        "采集时刻": values.get("采集时刻") or values.get("period"),
        "数值": values.get("数值") or values.get("value") or values.get("新值"),
        "单位": values.get("单位") or values.get("unit"),
        "登记编号": values.get("登记编号") or values.get("读数编号") or values.get("reading_code"),
        "负责人": values.get("负责人") or values.get("submitter"),
        "备注说明": values.get("备注说明") or values.get("reason"),
    }
    mapped = {k: v for k, v in mapped.items() if v is not None}
    entry, missing = RawReadingService().create_entry(mapped)
    if missing:
        raise HTTPException(status_code=422, detail={"missing": missing})
    return {"ok": True, "message": "采集读数已登记", "entry": entry}


# ---------------------------------------------------------------------------
# FastAPI 路由：归集批次选择 / 确认 / 重办 / 下一版 / 送审 / 回执
# ---------------------------------------------------------------------------

@batch_router.post("/api/batches", summary="登记归集批次工作流（可直接提交中文字段）")
def register_batch(body: BatchRegisterBody) -> dict[str, Any]:
    from app.services.agg_batch import AggBatchService

    raw = body.values or {}
    mapped = {
        "覆盖桥段": raw.get("覆盖桥段") or raw.get("bridge") or raw.get("bridge_seg"),
        "时间窗口": raw.get("时间窗口") or raw.get("time_window") or raw.get("window"),
        "采读数": raw.get("采读数") or raw.get("readings") or raw.get("selected_readings"),
        "批次状态": raw.get("批次状态"),
        "登记编号": raw.get("登记编号") or raw.get("batch_code") or raw.get("batch_no"),
        "负责人": raw.get("负责人") or raw.get("owner"),
        "备注说明": raw.get("备注说明") or raw.get("remark"),
    }
    mapped = {k: v for k, v in mapped.items() if v is not None}
    entry, missing = AggBatchService().create_entry(mapped)
    if missing:
        raise HTTPException(status_code=422, detail={"missing": missing})
    code = norm_text(mapped.get("登记编号")) or f"AGG-{entry['id']}"
    with database() as conn:
        ts = now_ts()
        conn.execute(
            "INSERT INTO batches(batch_code, batch_id, status, latest_receipt_no, created_at, updated_at) "
            "VALUES (?, ?, '草稿', '', ?, ?) ON CONFLICT(batch_code) DO UPDATE SET batch_id=excluded.batch_id",
            (code, entry["id"], ts, ts),
        )
    return {"ok": True, "message": f"归集批次 {code} 已登记", "batch_code": code, "entry": entry,
            "batch": get_batch_view(code)}


@batch_router.get("/api/batches", summary="列出全部归集批次工作流状态")
def list_batches_endpoint() -> dict[str, Any]:
    views = list_batch_views()
    return {"items": views, "total": len(views)}


@batch_router.get("/api/batches/{batch_code}", summary="批次工作流全貌：选值绑定、更正预警、回执、送审结果与下一版提示")
def get_batch_endpoint(batch_code: str) -> dict[str, Any]:
    return get_batch_view(batch_code)


@batch_router.post("/api/batches/{batch_code}/select", summary="分析员把已核读数选入批次（绑定当时值版本）")
def select_endpoint(batch_code: str, body: SelectBody) -> dict[str, Any]:
    items = _items_from_body(body)
    selections = [select_reading(batch_code, item) for item in items]
    sync_batch_selections_to_workbench(batch_code)
    return {
        "ok": True,
        "message": f"已选入 {len(selections)} 条读数到批次 {batch_code}",
        "batch_code": norm_text(batch_code),
        "selections": selections,
        "batch": get_batch_view(batch_code),
    }


@batch_router.post("/api/batches/{batch_code}/check", summary="归集确认前核对已核读数的更正凭据（只读）")
def check_endpoint(batch_code: str) -> dict[str, Any]:
    return check_credentials(batch_code)


@batch_router.post("/api/batches/{batch_code}/confirm", summary="归集确认：核对更正凭据并出具不可变回执（竞争裁决点）")
def confirm_endpoint(batch_code: str, body: ConfirmBody | None = None) -> dict[str, Any]:
    actor = body.actor if body else None
    receipt = confirm_batch(batch_code, actor=actor)
    sync_batch_receipt_to_workbench(batch_code)
    return {
        "ok": receipt["ok"],
        "decision": receipt["decision"],
        "message": receipt["message"],
        "receipt": receipt,
        "batch": get_batch_view(batch_code),
    }


@batch_router.post("/api/batches/{batch_code}/redo", summary="未能确认后按复测新值重办：重绑版本并再次确认")
def redo_endpoint(batch_code: str, body: ConfirmBody | None = None) -> dict[str, Any]:
    actor = body.actor if body else None
    result = redo_batch(batch_code, actor=actor)
    sync_batch_receipt_to_workbench(batch_code)
    return {"ok": result["ok"], "message": result["message"], "receipt": result["receipt"],
            "rebound_count": result["rebound_count"], "batch": get_batch_view(batch_code)}


@batch_router.post("/api/batches/{batch_code}/next-version", summary="创建使用新值的下一版批次（历史原值批保持不变）")
def next_version_endpoint(batch_code: str, body: NextVersionBody | None = None) -> dict[str, Any]:
    body = body or NextVersionBody()
    view = create_next_version(
        batch_code,
        body.new_batch_code,
        auto_confirm=body.confirm,
        actor=body.actor,
    )
    sync_batch_selections_to_workbench(view["batch_code"])
    return view


@batch_router.post("/api/batches/{batch_code}/submit-review", summary="送审：按确认回执冻结依据生成送审结果（防回执/送审竞争不一致）")
def submit_review_endpoint(batch_code: str, body: ConfirmBody | None = None) -> dict[str, Any]:
    actor = body.actor if body else None
    result = submit_review(batch_code, actor=actor)
    # 核心事务已提交后再镜像台账，避免与工作流写事务嵌套抢锁。
    sync_batch_receipt_to_workbench(batch_code)
    return result


@batch_router.get("/api/batches/{batch_code}/receipts", summary="取回批次全部确认回执（重新进入后仍可查）")
def list_receipts_endpoint(batch_code: str) -> dict[str, Any]:
    view = get_batch_view(batch_code)
    return {"batch_code": norm_text(batch_code), "items": view["receipts"], "total": len(view["receipts"])}


@batch_router.get("/api/batches/{batch_code}/receipts/{receipt_no}", summary="取回单张确认回执（说明用了值 4 还是需按值 6 重办）")
def get_receipt_endpoint(batch_code: str, receipt_no: str) -> dict[str, Any]:
    return get_receipt(batch_code, receipt_no)


@batch_router.get("/api/batches/{batch_code}/review", summary="取回送审结果（其用值与确认回执严格一致）")
def get_review_endpoint(batch_code: str) -> dict[str, Any]:
    code = norm_text(batch_code)
    with database() as conn:
        row = conn.execute("SELECT * FROM submissions WHERE batch_code=?", (code,)).fetchone()
        if row is None:
            raise HTTPException(status_code=404, detail=f"批次 {code} 尚未送审")
        return submission_view(row)
