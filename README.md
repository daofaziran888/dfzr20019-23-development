# 桥梁结构监测数据总线服务

接收各桥址传感器上报的位移、应变与振动数据，按桥梁分段和采集周期归集，将分析批次结果推送至第三方评估平台。

运行 `make setup` 安装依赖，`make run` 启动服务。OpenAPI 规范位于 `/openapi.json`，交互式接口文档位于 `/docs`。运行 `make test` 检查服务契约。

```sh
curl http://127.0.0.1:8000/api/health
curl -X POST http://127.0.0.1:8000/api/dispatch/jobs -H 'Content-Type: application/json' -d '{"reference":"RADIO-017","message":"发送排期"}'
curl -X POST http://127.0.0.1:8000/api/dispatch/claim -H 'Content-Type: application/json' -d '{"worker":"node-01"}'
curl http://127.0.0.1:8000/api/dispatch/jobs
```

用领取响应中的 `id` 与 `token` 向 `POST /api/dispatch/jobs/{id}/ack` 发送完成回执。租约有效期为 60 秒。重复投递相同编号及内容会返回原记录，编号冲突或租约失效返回 HTTP 409。数据保存在 `backend/runtime/`。`POST /api/intake/{模块}` 按各模块的字段契约登记资料。

## 复测更正与归集确认（R81/B81 场景）

采集员对已确定要更正的读数提交复测新值时，**原值不被覆盖**：读数值按 `(传感器编号, 采样时段)` 身份追加版本（v1 原值/原单位/原始凭证，v2 复测值/新单位/更正回执），旧值、旧单位与回执均可独立取回。更正申请以 `更正申请编号` 为幂等键，重复提交只返回同一更正与同一新值版本；同编号不同内容返回 409。更正严格绑定同一设备和采样时段，另一台设备上的同号读数不共享更正结果。

分析员把读数选入归集批次时绑定当时的值版本；归集确认在单个 SQLite 立即写事务内核对全部已选读数的更正凭据，并出具不可变回执：

- 确认先于更正提交：回执 `confirmed_original`，冻结原值（如 R81=4、`B81-RCPT-1`）。此后到达的更正不重写该历史批；`GET /api/corrections/{id}` 的 `受影响批次` 与 `下一版起用新值` 会指明新值从下一版批次（如 `B81-V2`）开始使用。
- 更正先生效而选择仍绑旧版：回执 `blocked_correction`（`B81-RCPT-1`），明确“未能确认，需按值 6 重办”，且禁止送审（409）；调用 `POST /api/batches/B81/redo` 重绑新版本并再次确认，得到 `confirmed_corrected` 回执（`B81-RCPT-2`，用值 6）后才能送审。
- `POST /api/batches/B81/submit-review` 的送审结果**只从最新确认回执冻结的依据生成**，因此任何竞争次序下都不会出现“回执说 4、送审按 6”。已送审批次锁定，再次确认/重办/选读数均返回 409；重复送审幂等返回原结果。
- 回执与送审结果持久化在 `backend/runtime/correction.sqlite3`，服务重启或重新进入后仍可通过回执接口取回。

主要接口（字段同时接受中文业务名与英文别名，完整契约见 `/openapi.json`）：

```sh
# 1) 登记读数 R81=4（也可走 POST /api/intake/raw_reading）
curl -X POST http://127.0.0.1:8000/api/intake/raw_reading -H 'Content-Type: application/json' \
  -d '{"传感器编号":"D81","采集时刻":"2026-12-05T08:00","数值":"4","单位":"mm","登记编号":"R81"}'
# 2) 登记归集批次 B81，并把 R81 选入（绑定值 4 的 v1 版本）
curl -X POST http://127.0.0.1:8000/api/intake/agg_batch -H 'Content-Type: application/json' \
  -d '{"覆盖桥段":"桥81","时间窗口":"2026-12-05","采读数":"R81","登记编号":"B81"}'
curl -X POST http://127.0.0.1:8000/api/batches/B81/select -H 'Content-Type: application/json' \
  -d '{"读数编号":"R81","传感器编号":"D81","采样时段":"2026-12-05T08:00"}'
# 3) 采集员提交复测值 6（同一申请编号重复提交返回同一版本；也可用 /api/intake/reading_correction）
curl -X POST http://127.0.0.1:8000/api/corrections -H 'Content-Type: application/json' \
  -d '{"更正申请编号":"REQ-R81-01","读数编号":"R81","传感器编号":"D81","采样时段":"2026-12-05T08:00","新值":"6","单位":"mm","采集员":"采集员甲"}'
# 4) 分析员归集确认（竞争裁决点）；若更正已生效且仍绑 v1，返回 blocked 回执
curl -X POST http://127.0.0.1:8000/api/batches/B81/confirm -H 'Content-Type: application/json' -d '{"确认人":"分析员乙"}'
curl http://127.0.0.1:8000/api/batches/B81/receipts
# 5a) 被拦截时按新值 6 重办并再次确认，然后送审（送审用值与回执严格一致）
curl -X POST http://127.0.0.1:8000/api/batches/B81/redo -H 'Content-Type: application/json' -d '{}'
curl -X POST http://127.0.0.1:8000/api/batches/B81/submit-review -H 'Content-Type: application/json' -d '{}'
# 5b) 若首次确认已按 4 通过（历史批），创建使用 6 的下一版批次再确认、送审
curl -X POST http://127.0.0.1:8000/api/batches/B81/next-version -H 'Content-Type: application/json' \
  -d '{"新批次编号":"B81-V2"}'
curl -X POST http://127.0.0.1:8000/api/batches/B81-V2/confirm -H 'Content-Type: application/json' -d '{}'
curl -X POST http://127.0.0.1:8000/api/batches/B81-V2/submit-review -H 'Content-Type: application/json' -d '{}'
# 旧值/旧单位/回执与版本历史独立取回
curl 'http://127.0.0.1:8000/api/readings/R81/versions?device_id=D81&period=2026-12-05T08:00'
curl http://127.0.0.1:8000/api/corrections/REQ-R81-01
```

通用资源路由同样可用：`POST /api/reading_correction`（包装在 `{"values": {...}}` 中）、`GET /api/reading_correction`、`GET /api/reading_correction/{id}`；`POST /api/agg_batch/{id}/actions` 支持动作 `选择读数`（参数放 `values`）、`归集确认`、`核对更正凭据`、`按新值重办`、`创建下一版`、`送审`；`POST /api/raw_reading/{id}/actions` 支持 `提交复测更正`（`values.新值`）。`make test` 包含 `tests/test_correction_flow.py`，覆盖幂等、设备隔离、两种竞争分支、重办/下一版、回执与送审一致性及并发竞争。
