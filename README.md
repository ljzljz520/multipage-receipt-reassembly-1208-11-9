# posmerge — 长票续页识读与合并

卷纸打印超长时会被切成多张物理页。本工具把同一票根号的物理页重新拼成一整票商品明细，并在收款底签（台账）上对账。

## 运行

```bash
python3 -m posmerge.server --port 8765
# 打开 http://127.0.0.1:8765/
```

前端有：

- **交接班日结页**：三个收银员班次（SH-1 夜班 00:00–08:00 / C1、SH-2 早班 08:00–16:00 / C2、SH-3 中班 16:00–24:00 / C3）各自的笔数、现金账与电子款账（整数分），逐分与财务 900 笔记录轧平；每张跨换班节点的长票可展开反查另一班代打的续页（页号、打印时间、打印收银员、所属班、收款方式概率）。
- **两进程前后页互换校验**：页面按钮实跑两个 fork 进程分别吃同一跨班票的前页/后页，再互换输入重跑，展示各页收款方式概率相对单票参考的最大偏移（阈值 0.0002）以及跨班归属、尾款的一致性。
- **双核重算 50 万班账**：页面按钮调用双核聚合，展示端到端耗时（要求 < 2 秒）、行/秒与三班现金/电子分账。
- **调换工作进程回传顺序**：故意让两个工作进程（w1/w2）的分页批次倒序回传，用于测乱序；日结面板另有「前/后页互换重跑」开关，重算结果与常规完全一致。
- **按票根号翻查**：输入 `T-000` 或 `R-7777`（可加售卖点 S1/S2），列出合并后整票逐行明细与后验概率。
- **待复核清单**：每个工作进程实际行框回溯到的物理页。
- **吞吐自检**：四核满跑 1800 页/分下限。

API：`GET /api/state`、`POST /api/run {"swap":bool}`、`GET /api/ticket?key=&store=`、
`GET /api/review`、`GET /api/benchmark?workers=4`；
日结相关：`GET /api/daily`（三班日结页全量 JSON）、`POST /api/daily/run {"swap":bool}`、
`GET /api/daily/ticket?ticket=SH-T0306`（跨班票逐页反查）、
`GET /api/payment-order-check`（两进程前后页互换 + 0.0002 漂移校验）、
`GET /api/recompute?n=500000&workers=2`（双核班账重算）。

## 测试

```bash
python3 -m unittest tests.test_merge -v          # 长票合并原有 15 个测试
python3 -m unittest tests.test_shift_daily -v    # 交接班日结 25 个验收测试
python3 -m unittest discover -s tests            # 全部 40 个测试
# 独立进程的收款方式概率探针（PYTHONHASHSEED 无关）：
echo '{"pages":[...RawPage dict...]}' | python3 -m posmerge.payprobe
```

## 交接班日结（`posmerge.shift`，兼容导出 `posmerge.settlement` / `posmerge.daily`）

日结口径直接消费续页识读抽出的页脚证据：`收款方式/支付方式`（现金、微信、支付宝、银行卡）、
`尾款/实收金额`、`收款流水号`、`收款时间 HH:MM`、`当班收银员`。收款方式后验只使用
**帧内局部证据**（关键词命中 + 页脚佐证 + 行置信度 + sha256 稳定抖动），不做批内归一化，
因此推理顺序、进程划分与 `PYTHONHASHSEED` 都不改变概率。

| 任务条款 | 落点与实测（种子 20261212 语料） |
| --- | --- |
| 三班共 900 笔，现金/电子两本账逐分轧平 | `generate_shift_corpus` 固定 3×300=900 笔；`settle_shift_corpus` 整数分对账，默认语料现金 ¥419,471.37、电子 ¥681,071.52，`audit == []`、`balanced == true` |
| 跨换班节点打完的长票按最终落袋收款时间归整单 | `extract_ticket_payment` 取末页收款时间，`shift_at_minute` 环形班窗归属；30 张跨班票每班 10 张，归属班次与尾款和财务记录完全一致 |
| 页上反查另一班代打的续页，便于现金/电子分别对清 | `DailyPage.cross_shift_tickets[*].proxy_pages` 记录原始帧的页号/打印时刻/收银员/归属班；`GET /api/daily/ticket` 给出整票逐页痕迹，UI 橙色标记代打页 |
| 中途重打/补打任何一页绝不二次入账 | 双闸：`MergeEngine` 内容摘要去重 + 平账卷冻结拒重；`PostingJournal` 以收款流水号为幂等键。21 帧重打/补打（含 3 帧重复重打）后仍恰好 900 笔入账；整批再喂两遍 journal 拦截 900 次重复 |
| 两进程前/后页 + 互换，概率偏移 < 0.0002 | `payment_order_check` 用 fork `Pool`/`Queue` 实跑指定长票 `SH-T0306`（20 页，前 10/后 10），相对单票参考 `worst_drift = 0.0`（阈值 0.0002），互换两轮结果位级一致；`posmerge.payprobe` 子进程在 `PYTHONHASHSEED=0/random` 下同样达标 |
| 双核重算 50 万条班账 < 2 秒 | `recompute_shift_records` / `benchmark_recompute`：紧凑 `(班索引, 现/电, 分)` 行半切给 2 个 fork 进程聚合后合并六格；实测约 0.16–0.20s，且与单进程 `aggregate_compact` 逐分相等 |
| 资源受限不影响结账 | `ResourceBudget` 溢写 JSONL 并在 `pages_of()` 回读；64 页/8 票紧预算测试溢出 4293 页并全部回读，总额不变 |

## 核心规则

| 需求 | 落点 |
| --- | --- |
| 尾页孤行也计入合并 | 页归属取自商品行 SKU，不靠页数或行数下限；`MergeEngine._finalize` 逐行求和 |
| 两个柜台从各自第 1 页送、绝不串票 | 票键为 `(store 来自行框, ticket)`；stub 冲突时以行框为准（`parse_page`） |
| 混批与单票逐行后验差 ≤ 0.0003 | `line_posteriors` 只依赖行/帧内证据，不做批内归一化 |
| 同根号双店、先送另一家全套尾页 | 行框识别真实售卖点；已平账卷进入 `_frozen`，后续重送被拒并留在复核清单 |
| 已平账卷不重新入账 | `_frozen` + `_rebook_refused`；`reconcile` 报告 `rebook_blocked` |
| 缺页/完卷/溢出金额对账 | `reconcile` 逐票比对合并额、溢出与底签合计 |
| 错序恢复受同一资源限制 | `ResourceBudget` 溢出到磁盘再回读，结果不变（`test_tight_buffer...`） |
| 四核 1800 页/分 | `pipeline.run_pipeline` 多进程解析 + 单合并进程；`ThroughputTests` 固化下限 |

## 语料（`dataset.generate_dataset`）

50 张声明票根、2421 张物理页，含：孤行尾页、溢出票（合计 > 行和）、3 张冻结未打印票、
2 张同根号（`R-7777`）不同售卖点、以及 7 帧「先送另一家」的重送尾页。金额一律整数分。

## 日结语料（`posmerge.shift.generate_shift_corpus`）

固定种子 `20261212` 生成 `S1` 门店 `2026-12-12` 的交接班场景：3 个班次各 300 笔收款记录
（共 900 笔、900 张票根、收款流水 `PAY20261212-0001..0900`），方法权重现金 .38 / 微信 .34 /
支付宝 .20 / 银行卡 .08；其中 30 张跨换班节点长票（每班边界 10 张，含 SH-1 跨过零点、
由 SH-3/C3 在前一日深夜代打的负分钟时间戳续页），长票 10–20 页、每张含 3–8 张代打续页；
另有 10 帧中途换页重打、8 帧关账后末页补打、3 帧重复重打，共 21 个重打帧/事件。
页脚打印的收款方式、尾款、流水、收款时间与财务记录同源，因此识别结果与 900 笔财务账可逐分审计。
