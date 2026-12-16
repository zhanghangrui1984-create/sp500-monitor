# 标普500正式模型 v17 每日报告

2026-12-16 起，标普 500、纳指 100、VIX 逐项优先取 Yahoo，缺少交易日收盘价时分别尝试 FRED 的 `SP500`、`NASDAQ100`、`VIXCLS`。只补对应日期的实测收盘价，保留已有历史。主源恢复后自动优先使用主源。启用备用源的日期、原因和原始证据进入数据归档。8 只 ETF 仍取 Yahoo 复权价。当前采集版本为 `live-data-20261216-fred-index-backup`。

2026-11-05 CPI单月补缺：按用户确认，单个月份缺失且前后相邻月的官方原值均已取得时，以两值算术平均补入计算序列，再计算同比。官方原始`CPIAUCSL.csv`保留；`CPIAUCSL_calculation.csv`保存原值、计算值与补值标记，`cpi_imputations.json`保存邻月及公式证据，并随每日ZIP归档。多处独立单月缺口分别处理；连续多月、两端缺口或邻月尚未发布时不外推、不连锁填补。官方以后补发原值时自动替换估计值。该次采集版本`live-data-20261105-cpi-gap1-fcs14d`，FCS仍为至少1天配对、来源周末超过14天未知。

2026-11-03日报格式更新：沿用纳指日报要求，邮件正文与两页DOCX按3组入场、2组离场列示结果及因子“达标／未达标／待确认”，保留全部／任一条件关系。正文不列来源、算法或长篇输入明细；完整快照、因子原值、线上CSV/JSON数据库、来源及算法另存ZIP。邮件只附DOCX，ZIP保存至专用私有仓库[sp500-monitor-archive](https://github.com/zhanghangrui1984-create/sp500-monitor-archive)的`latest/data.zip`，DOCX保存为`latest/report.docx`；每次Git提交及`runs/运行编号-尝试次数.json`保留历史记录。完整ZIP不进入公开仓库或公开Actions制品。定时报告先归档成功，再发送邮件。无模型和采集规则变更。

2026-10-31采集修正：FCS每个完整周按实际有效配对天数求均值（至少1天）；空周仅在距来源周末14个日历日内沿用，第15天起未知，旧值仅供核查，不能据此确认金融离场。CFNAI按官方发布日历沿用，不再按月初80天清空；Yahoo日线末行延迟时核验常规收盘报价补齐，JSON及数据完整性失败重试。采集版本`live-data-20261031-fcs14d`，详见下方因子文档。手动工作流默认验证不发邮件，定时日报继续发送。

运行正式模型的三个入场、独立金融离场和三情景统一离场，每天北京时间06:30由原GitHub Actions工作流启动，计算美股最近已完成交易日的因子并发送HTML邮件。周末仍发报告并注明上一交易日。

- [全部因子获取、计算、发布时间和缺数处理](docs/因子获取与计算_v17.md)
- [正式模型配置](monitor_v17/model.json)
- [历史逐日一致性验证](tests/fixtures/parity_summary.json)
- [每日运行记录](https://github.com/zhanghangrui1984-create/sp500-monitor/actions)

配置使用原仓库Secrets：`FRED_API_KEY`、`EMAIL_ADDRESS`、`EMAIL_PASSWORD`。默认发给原发件邮箱；可选变量`EMAIL_RECEIVER`。代码不保存密钥。此前旧版本曾把凭据写入公开Git历史，需在相应服务中轮换旧凭据；本次不重写历史。

```sh
pip install -r requirements.txt
python -m unittest discover -s tests -v
python -m monitor_v17.main --no-email
python -m monitor_v17.main
```

报告只提供模型信号，不维护用户实际持仓或提交交易。旧十触发器版本仅作历史存档，不能作为当前生产入口。
