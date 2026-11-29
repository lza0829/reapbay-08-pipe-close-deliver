# Reapbay · 收尸湾

系统与底层 · 操作系统/内核子系统模拟：进程树 → 信号投递 → 退出落账 → 僵尸收割 / 孤儿过继 → 收尸验互证。

- 前端 http://127.0.0.1:7300
- 接口 http://127.0.0.1:12300

## 08 · 管道关闭投递

写端 `close` / `shutdown` 与 SIGPIPE 投递**同票**（同一 `BEGIN IMMEDIATE` 事务）。

正确性钉死：管道关闭一旦对外宣称生效（写端态=已关），目标侧必须有投递证据；
「已关宣称」与「目标无令」并存即**假关闭**，校验口 `valid=false`、错码 `PIPE_GHOST`。

- 硬约束
  - 关闭写与投递同票：插廊令失败整票回滚，管道态回到关前
  - 关闭对目标退出抢锁：事务内复查目标态，僵尸/已收 → 失败闭（`PIPE_GHOST`）
  - 关闭写到一半（故障注入 `插令前`/`落臂后`）→ 回滚到关前
  - `pipe-` 令绑死管道号 + 目标 pid，邻管道借用即假
- 关闭物化互斥（建管时定臂，核证只吃本管一条路径，绝不戳链双写）
  - `close_gen_stamp` 世代戳臂：管道行 `close_gen` 戳（与令号派生绑定）+ 廊令，缺令整票撤回
  - `pipe_evt_chain` 事件链臂：`管道事件` 表 `seq + tail_hash` 哈希链，令挂链尾，缺节点不得宣称已关
  - 抹戳 / 抹链尾后「关闭灯」仍亮，但核验按各自路径独立判否——灯与证据可分开
- SIGPIPE：读端仍开且目标活着 → 廊行 `signo=13` 的 `pipe-` 令；双端皆关无令亦为真关闭
- 双端皆关后 `reopen`：世代 +1，旧 `pipe-` 令作废、旧戳/旧链不得复用
- 查询口：`GET /pipe/close/{pipe}` —— 回管道号、宣称、令号、证据形态、valid

### 预置夹具 `fixtures/08-pipe-close-deliver/`

两套物化臂子目录 × 两套读端态：

```
close_gen_stamp/pipe_ro_open.json      close_gen_stamp/pipe_both_closed.json
pipe_evt_chain/pipe_ro_open.json       pipe_evt_chain/pipe_both_closed.json
```

装载：`POST /api/pipe/fixture/{臂}/{场景}`（如 `.../close_gen_stamp/pipe_ro_open`）。

### 自动化

```bash
cd backend
python tests/assert_pipe_sig.py    # 同票/假关闭/回滚/令绑定/reopen/收尸隔离 断言
python tests/pipe_exit_race.py     # 关闭与目标退出多轮撞车，验抢锁失败闭
python -m unittest discover -s tests -p 'test_*.py'
```
