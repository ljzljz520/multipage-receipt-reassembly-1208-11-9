# posmerge — 长票续页识读与合并

卷纸打印超长时会被切成多张物理页。本工具把同一票根号的物理页重新拼成一整票商品明细，并在收款底签（台账）上对账。

## 运行

```bash
python3 -m posmerge.server --port 8765
# 打开 http://127.0.0.1:8765/
```

前端有：

- **调换工作进程回传顺序**：故意让两个工作进程（w1/w2）的分页批次倒序回传，用于测乱序。
- **按票根号翻查**：输入 `T-000` 或 `R-7777`（可加售卖点 S1/S2），列出合并后整票逐行明细与后验概率。
- **待复核清单**：每个工作进程实际行框回溯到的物理页。
- **吞吐自检**：四核满跑 1800 页/分下限。

API：`GET /api/state`、`POST /api/run {"swap":bool}`、`GET /api/ticket?key=&store=`、
`GET /api/review`、`GET /api/benchmark?workers=4`。

## 测试

```bash
python3 -m unittest tests.test_merge -v
```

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
