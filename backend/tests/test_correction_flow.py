"""复测更正 / 归集确认一致性工作流的契约测试。

使用隔离的临时更正库与台账库，直接驱动领域服务与工作流函数，覆盖题目全部
关键不变量：幂等更正、同设备+时段身份、同号异设备隔离、原值版本可取回、
竞争裁决回执、拦截重办、下一版新值、回执与送审严格一致、并发竞争。
"""
from __future__ import annotations

import json
import os
import sqlite3
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import patch

from fastapi import HTTPException

from app import correction_feature as cf
from app.schemas import ActionPayload

# 进程内最初的默认台账单例（make test 的 CWD 为 backend/，对应 runtime/workbench.sqlite3），
# 测试结束后还原，避免影响同进程后续测试模块。
import app.store as _store_mod  # noqa: E402

_PRISTINE_STORE = _store_mod.store


def reading_row(rid, code, device, period, value, unit="mm"):
    return {
        "id": rid,
        "status": "已确认",
        "pending": False,
        "abnormal": False,
        "传感器编号": device,
        "采集时刻": period,
        "数值": str(value),
        "单位": unit,
        "登记编号": code,
        "负责人": "采集员",
        "生效版本": "v1",
        "备注说明": "",
    }


def batch_row(bid, code, readings="R81"):
    return {
        "id": bid,
        "status": "草稿",
        "pending": True,
        "abnormal": False,
        "覆盖桥段": "桥-81",
        "时间窗口": "2026-12-05",
        "采读数": readings,
        "批次状态": "草稿",
        "登记编号": code,
        "负责人": "分析员",
        "生效版本": "",
        "备注说明": "",
    }


class CorrectionFlowTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self.tmp.name)
        self.corr_db = self.dir / "correction.sqlite3"
        self.wb_db = self.dir / "workbench.sqlite3"
        self.env_patch = patch.dict(os.environ, {
            "CORRECTION_DB": str(self.corr_db),
            "WORKBENCH_DB": str(self.wb_db),
        })
        self.env_patch.start()
        self._seed_workbench()
        self._rebind_store()

    def tearDown(self):
        self._restore_store()
        self.env_patch.stop()
        self.tmp.cleanup()

    # -- 台账夹具 ---------------------------------------------------------
    def _seed_workbench(self):
        conn = sqlite3.connect(self.wb_db)
        try:
            conn.execute(
                "CREATE TABLE IF NOT EXISTS modules (name TEXT PRIMARY KEY, records TEXT NOT NULL)"
            )
            conn.execute(
                "INSERT OR REPLACE INTO modules VALUES ('raw_reading', ?)",
                (json.dumps([
                    reading_row(1, "R81", "D81", "T1", 4),
                    reading_row(2, "R81", "D99", "T2", 7),
                    reading_row(3, "R90", "D90", "T90", 4),
                ], ensure_ascii=False),),
            )
            conn.execute(
                "INSERT OR REPLACE INTO modules VALUES ('agg_batch', ?)",
                (json.dumps([
                    batch_row(1, "B81"),
                    batch_row(2, "B99"),
                    batch_row(3, "B90", readings="R90"),
                ], ensure_ascii=False),),
            )
            conn.commit()
        finally:
            conn.close()

    def _rebind_store(self):
        import app.services.base as base_mod
        import app.services.agg_batch as agg_mod
        import app.services.raw_reading as raw_mod

        new_store = _store_mod.Store()  # 读取已 patch 的 WORKBENCH_DB
        self._service_store_modules = (base_mod, agg_mod, raw_mod)
        _store_mod.store = new_store
        base_mod.store = new_store
        agg_mod.store = new_store
        raw_mod.store = new_store
        self.store = new_store

    def _restore_store(self):
        import app.services.base as base_mod
        import app.services.agg_batch as agg_mod
        import app.services.raw_reading as raw_mod
        _store_mod.store = _PRISTINE_STORE
        base_mod.store = _PRISTINE_STORE
        agg_mod.store = _PRISTINE_STORE
        raw_mod.store = _PRISTINE_STORE

    # -- 辅助 --------------------------------------------------------------
    def correct_r81(self, key="REQ-R81-1", value=6, device="D81", period="T1"):
        return cf.submit_correction({
            "更正申请编号": key,
            "读数编号": "R81",
            "传感器编号": device,
            "采样时段": period,
            "新值": value,
            "单位": "mm",
            "采集员": "采集员-甲",
            "更正原因": "复测",
        })

    def select_b81(self, code="B81", reading="R81", device="D81", period="T1"):
        return cf.select_reading(code, {
            "reading_code": reading, "device_id": device, "period": period,
        })

    # -- 用例 --------------------------------------------------------------
    def test_idempotent_correction_keeps_original_versions_and_receipts(self):
        self.select_b81()
        first = self.correct_r81()
        self.assertEqual(first["新值"], "6")
        self.assertEqual(first["原值"], "4")
        self.assertEqual(first["原单位"], "mm")
        self.assertEqual(first["新值版本"], 2)
        self.assertTrue(first["更正回执"])
        self.assertEqual(len(first["值版本历史"]), 2)

        replay = self.correct_r81()
        self.assertTrue(replay["replayed"])
        self.assertEqual(replay["id"], first["id"])
        self.assertEqual(replay["更正回执"], first["更正回执"])
        self.assertEqual(len(replay["值版本历史"]), 2)

        with self.assertRaises(HTTPException) as ctx:
            self.correct_r81(key="REQ-R81-1", value=9)
        self.assertEqual(ctx.exception.status_code, 409)

        versions = cf.reading_versions("R81", device_id="D81", period="T1")
        self.assertEqual(versions["原值"], "4")
        self.assertEqual(versions["原单位"], "mm")
        self.assertTrue(versions["版本历史"][0]["凭证回执"])
        self.assertEqual(versions["版本历史"][1]["值"], "6")
        self.assertEqual(
            versions["版本历史"][1]["凭证回执"], first["更正回执"]
        )
        fetched = cf.get_correction_by_ref(str(first["id"]))
        self.assertEqual(fetched["原值"], "4")
        self.assertEqual(fetched["原单位"], "mm")

    def test_same_code_other_device_does_not_share_correction(self):
        self.select_b81("B81", "R81", "D81", "T1")
        self.select_b81("B99", "R81", "D99", "T2")
        self.correct_r81()  # 只更正 D81/T1

        other = cf.reading_versions("R81", device_id="D99", period="T2")
        self.assertEqual(len(other["版本历史"]), 1)
        self.assertEqual(other["当前值"], "7")

        b99 = cf.confirm_batch("B99")
        self.assertEqual(b99["decision"], "confirmed_original")
        self.assertEqual(b99["used"][0]["value"], "7")

        # 更正身份不一致的申请必须被拒绝，而不是落到同号读数上。
        with self.assertRaises(HTTPException) as ctx:
            cf.submit_correction({
                "更正申请编号": "REQ-WRONG",
                "读数编号": "R81",
                "传感器编号": "D81",
                "采样时段": "T2",  # 设备 D81 没有 T2 登记
                "新值": 6,
            })
        self.assertEqual(ctx.exception.status_code, 409)

    def test_confirm_original_branch_then_review_matches_receipt(self):
        self.select_b81()
        receipt = cf.confirm_batch("B81", actor="分析员")
        self.assertEqual(receipt["decision"], "confirmed_original")
        self.assertTrue(receipt["ok"])
        self.assertEqual(receipt["used"][0]["value"], "4")
        self.assertEqual(receipt["receipt_no"], "B81-RCPT-1")

        corr = self.correct_r81()
        # 更正响应把 B81 标为已确认历史批，并指向下一版起用新值。
        affected = {b["批次编号"]: b for b in corr["受影响批次"]}
        self.assertIn("B81", affected)
        self.assertIn("原值", affected["B81"]["批次状态"])
        self.assertEqual(corr["下一版起用新值"]["版本号"], 2)

        review = cf.submit_review("B81")
        self.assertEqual(review["receipt_no"], "B81-RCPT-1")
        self.assertEqual(review["review_result"]["readings"][0]["value"], "4")

        # 重新进入后回执与送审仍一致可取。
        again = cf.get_receipt("B81", "B81-RCPT-1")
        self.assertEqual(again["used"][0]["value"], "4")
        self.assertEqual(cf.get_batch_view("B81")["submission"]["receipt_no"], "B81-RCPT-1")

        # 已送审锁定：确认/重办/选读数均拒绝。
        for func in (lambda: cf.confirm_batch("B81"), lambda: cf.redo_batch("B81")):
            with self.assertRaises(HTTPException) as ctx:
                func()
            self.assertEqual(ctx.exception.status_code, 409)
        with self.assertRaises(HTTPException):
            cf.select_reading("B81", {"reading_code": "R81"})

        # 下一版批次使用新值 6 并可确认、送审。
        nxt = cf.create_next_version("B81", "B81-V2")
        self.assertEqual(nxt["selections"][0]["绑定用值"], "6")
        nreceipt = cf.confirm_batch("B81-V2")
        self.assertEqual(nreceipt["decision"], "confirmed_corrected")
        self.assertEqual(nreceipt["used"][0]["value"], "6")
        nreview = cf.submit_review("B81-V2")
        self.assertEqual(nreview["review_result"]["readings"][0]["value"], "6")
        self.assertEqual(nreview["receipt_no"], "B81-V2-RCPT-1")

    def test_blocked_branch_requires_redo_with_new_value(self):
        # 分析员先把值 4 的 R81 选入 B81（绑定 v1），更正 6 随后生效。
        self.select_b81()
        self.correct_r81(key="REQ-BLOCK-1")
        receipt = cf.confirm_batch("B81")
        self.assertFalse(receipt["ok"])
        self.assertEqual(receipt["decision"], "blocked_correction")
        self.assertEqual(receipt["receipt_no"], "B81-RCPT-1")
        self.assertIn("6", receipt["message"])
        self.assertTrue(receipt["correction_checks"][0]["needs_redo"])
        self.assertEqual(
            receipt["correction_checks"][0]["effective_correction"]["新值"], "6"
        )

        with self.assertRaises(HTTPException) as ctx:
            cf.submit_review("B81")
        self.assertEqual(ctx.exception.status_code, 409)

        report = cf.check_credentials("B81")
        self.assertTrue(report["needs_redo"])

        redone = cf.redo_batch("B81", actor="分析员")
        new_receipt = redone["receipt"]
        self.assertTrue(redone["ok"])
        self.assertEqual(new_receipt["decision"], "confirmed_corrected")
        self.assertEqual(new_receipt["attempt"], 2)
        self.assertEqual(new_receipt["used"][0]["value"], "6")
        self.assertEqual(new_receipt["receipt_no"], "B81-RCPT-2")

        review = cf.submit_review("B81")
        self.assertEqual(review["receipt_no"], "B81-RCPT-2")
        self.assertEqual(review["review_result"]["readings"][0]["value"], "6")

        view = cf.get_batch_view("B81")
        self.assertEqual(len(view["receipts"]), 2)
        self.assertEqual(view["latest_receipt"]["decision"], "confirmed_corrected")

    def test_lazy_import_from_batch_caidu_field(self):
        # B90 的台账 采读数 就是 "R90"，未显式选择；确认时惰性导入。
        receipt = cf.confirm_batch("B90")
        self.assertEqual(receipt["decision"], "confirmed_original")
        self.assertEqual(receipt["used"][0]["reading_code"], "R90")
        self.assertEqual(receipt["used"][0]["value"], "4")

    def test_lazy_import_then_correction_blocks(self):
        # 模拟“R90 已被选进 B90（绑定原值 v1）”：先惰性导入建立 v1 绑定，
        # 更正 6 随后生效，此时首次确认必须被拦截。
        self.assertEqual(cf.ensure_selections_from_workbench("B90"), 1)
        cf.submit_correction({
            "更正申请编号": "REQ-R90-1", "读数编号": "R90",
            "传感器编号": "D90", "采样时段": "T90", "新值": 6,
        })
        receipt = cf.confirm_batch("B90")
        self.assertEqual(receipt["decision"], "blocked_correction")
        self.assertIn("6", receipt["message"])

    def test_concurrent_correction_and_confirm_never_diverge(self):
        rounds = 10
        for i in range(rounds):
            code_r, code_b = f"RC{i}", f"BC{i}"
            device, span = f"DEV{i}", f"SPAN{i}"
            # 直接写台账夹具。
            conn = sqlite3.connect(self.wb_db)
            try:
                rows = json.loads(conn.execute(
                    "SELECT records FROM modules WHERE name='raw_reading'"
                ).fetchone()[0])
                rows.append(reading_row(1000 + i, code_r, device, span, 4))
                conn.execute("UPDATE modules SET records=? WHERE name='raw_reading'",
                             (json.dumps(rows, ensure_ascii=False),))
                brows = json.loads(conn.execute(
                    "SELECT records FROM modules WHERE name='agg_batch'"
                ).fetchone()[0])
                brows.append(batch_row(1000 + i, code_b, readings=code_r))
                conn.execute("UPDATE modules SET records=? WHERE name='agg_batch'",
                             (json.dumps(brows, ensure_ascii=False),))
                conn.commit()
            finally:
                conn.close()
            cf.select_reading(code_b, {"reading_code": code_r, "device_id": device, "period": span})

            barrier = threading.Barrier(2)
            out: dict[str, object] = {}

            def confirm():
                barrier.wait()
                out["receipt"] = cf.confirm_batch(code_b)

            def correct():
                barrier.wait()
                out["corr"] = cf.submit_correction({
                    "更正申请编号": f"REQ-{code_r}", "读数编号": code_r,
                    "传感器编号": device, "采样时段": span, "新值": 6,
                })

            t1 = threading.Thread(target=confirm)
            t2 = threading.Thread(target=correct)
            t1.start(); t2.start(); t1.join(); t2.join()

            receipt = out["receipt"]
            corr = out["corr"]
            self.assertEqual(corr["新值版本"], 2)
            if receipt["decision"] == "confirmed_original":
                self.assertEqual(receipt["used"][0]["value"], "4")
                review = cf.submit_review(code_b)
                self.assertEqual(review["review_result"]["readings"][0]["value"], "4")
                self.assertEqual(review["receipt_no"], receipt["receipt_no"])
            else:
                self.assertEqual(receipt["decision"], "blocked_correction")
                self.assertIn("6", receipt["message"])
                with self.assertRaises(HTTPException):
                    cf.submit_review(code_b)
                redone = cf.redo_batch(code_b)
                self.assertEqual(redone["receipt"]["used"][0]["value"], "6")
                review = cf.submit_review(code_b)
                self.assertEqual(review["review_result"]["readings"][0]["value"], "6")
                self.assertEqual(review["receipt_no"], redone["receipt"]["receipt_no"])

    def test_concurrent_duplicate_application_single_version(self):
        self.select_b81("BDUP", "R81", "D81", "T1")
        barrier = threading.Barrier(2)
        results = []

        def submit():
            barrier.wait()
            results.append(cf.submit_correction({
                "更正申请编号": "REQ-DUP", "读数编号": "R81",
                "传感器编号": "D81", "采样时段": "T1", "新值": 6,
            }))

        threads = [threading.Thread(target=submit) for _ in range(2)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(len({r["id"] for r in results}), 1)
        self.assertEqual(len(results[0]["值版本历史"]), 2)

    # -- 通用资源动作接线 --------------------------------------------------
    def test_generic_agg_batch_actions_drive_workflow(self):
        from app.services.agg_batch import AggBatchService

        service = AggBatchService()
        # B81 在夹具中 id=1、登记编号 B81。
        entry, message = service.run_action(
            1, "选择读数",
            ActionPayload(action="选择读数", values={
                "读数编号": "R81", "传感器编号": "D81", "采样时段": "T1",
            }),
        )
        self.assertIsNotNone(entry)
        self.assertIn("R81", json.dumps(entry.get("已选读数"), ensure_ascii=False))

        entry, message = service.run_action(1, "归集确认", ActionPayload(action="归集确认"))
        self.assertEqual(entry["确认决定"], "confirmed_original")
        self.assertIn("4", entry["归集用值"])

        entry, _ = service.run_action(1, "送审", ActionPayload(action="送审"))
        self.assertEqual(entry["status"], "已送审")
        self.assertEqual(entry["送审结果"]["readings"][0]["value"], "4")

    def test_generic_raw_reading_correction_action(self):
        from app.services.raw_reading import RawReadingService

        service = RawReadingService()
        # raw_reading 夹具 id=1 即 R81/D81/T1/4。
        entry, message = service.run_action(
            1, "提交复测更正",
            ActionPayload(action="提交复测更正", values={"新值": 6, "更正申请编号": "REQ-ACTION-1"}),
        )
        self.assertIsNotNone(entry)
        self.assertEqual(entry["数值"], "6")
        self.assertIn("REQ-ACTION-1", message)
        view = cf.get_correction_by_ref("REQ-ACTION-1")
        self.assertEqual(view["新值"], "6")


if __name__ == "__main__":
    unittest.main()
