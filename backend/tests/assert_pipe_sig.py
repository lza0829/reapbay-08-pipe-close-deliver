#!/usr/bin/env python3
"""assert_pipe_sig.py —— 管道关闭投递正确性自动断言。

钉死不变量：
  1. 关闭写与 SIGPIPE 投递同票：读端仍开 → 廊行 pipe- 令 signo=13 且绑死目标 pid；
  2. 假关闭（已关宣称 + 目标无令 / 无戳 / 缺链节点）→ valid=False 且错码 PIPE_GHOST；
  3. 关闭事务写到一半 → 回滚，管道态回到关闭前；
  4. pipe- 令绑死管道+目标，邻管不得借用；
  5. 双端皆关无令亦为真关闭；reopen 后旧令作废、世代前进；
  6. close 与 shutdown 走同一条关闭路径；
  7. 收尸验不把管道当已收僵尸。

直接运行：python assert_pipe_sig.py   （退出码 0 全过，1 有失败）
"""

from __future__ import annotations

import os
import sys
import tempfile

os.environ.setdefault("数据目录", tempfile.mkdtemp(prefix="reapbay-pipe-assert-"))

# 让脚本在 tests/ 目录内直接跑也能 import app
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from app import seed  # noqa: E402
from app.db import 连接  # noqa: E402
from app.modules import 进程信号收尸, 管道关闭投递 as 管  # noqa: E402

失败清单: list[str] = []


def 检查(cond: bool, 名: str, 详情: str = "") -> None:
    if cond:
        print(f"  ✓ {名}")
    else:
        失败清单.append(f"{名} {详情}".strip())
        print(f"  ✗ {名} {详情}")


def 新库():
    seed.初始化库()
    c = 连接()
    进程信号收尸.演示复位(c)
    return c


def t_读端仍开_两臂都须有令():
    print("[1] 读端仍开：两臂关闭都必须同票投 SIGPIPE(13)")
    for 臂 in 管.两臂:
        c = 新库()
        进程信号收尸.登记进程(c, "31", "w", "1")
        进程信号收尸.登记进程(c, "32", "r", "1")
        管.建管(c, "p1", "32", "31", 臂)
        果 = 管.关闭管道(c, "p1", "close")
        廊 = c.execute("SELECT * FROM 信号廊 WHERE 令号=?", (果["令号"],)).fetchone()
        检查(果["令号"].startswith("pipe-"), f"[{臂}] 令号 pipe- 前缀", 果["令号"])
        检查(廊 is not None and 廊["signo"] == 13, f"[{臂}] 廊行 signo=13",
             None if 廊 else "无廊行")
        检查(廊 is not None and 廊["信号名"] == "SIGPIPE", f"[{臂}] 信号名 SIGPIPE")
        检查(廊 is not None and 廊["目标进程号"] == "32", f"[{臂}] 令绑死目标 pid=32")
        v = 管.核验管道(c, "p1")
        检查(v["valid"] and v["错码"] == "", f"[{臂}] 核验 valid", str(v["失败"]))
        检查(v["宣称"] == "已关" and v["令号"] == 果["令号"], f"[{臂}] 宣称/令号回传一致")
        c.close()


def t_双端皆关_无令亦真关():
    print("[2] 双端皆关：无 SIGPIPE 令也是真关闭")
    for 臂 in 管.两臂:
        c = 新库()
        进程信号收尸.登记进程(c, "41", "w", "1")
        进程信号收尸.登记进程(c, "42", "r", "1")
        管.建管(c, "p2", "42", "41", 臂)
        果 = 管.关闭管道(c, "p2", "shutdown", 读端亦关=True)
        检查(果["令号"] == "", f"[{臂}] 双端关无令")
        令数 = c.execute("SELECT COUNT(*) n FROM 信号廊 WHERE 令号 LIKE 'pipe-%'").fetchone()["n"]
        检查(令数 == 0, f"[{臂}] 廊内无 pipe- 令")
        v = 管.核验管道(c, "p2")
        检查(v["valid"] and v["需SIGPIPE"] is False, f"[{臂}] 无令仍 valid", str(v["失败"]))
        c.close()


def t_假关闭_抹令撤票():
    print("[3] 假关闭：抹廊令/抹戳/抹链尾 → PIPE_GHOST，且与灯能分开")
    # 世代戳臂：抹令
    c = 新库()
    进程信号收尸.登记进程(c, "31", "w", "1")
    进程信号收尸.登记进程(c, "32", "r", "1")
    管.建管(c, "pg", "32", "31", 管.世代戳臂)
    果 = 管.关闭管道(c, "pg")
    c.execute("DELETE FROM 信号廊 WHERE 令号=?", (果["令号"],))
    c.commit()
    v = 管.核验管道(c, "pg")
    检查(not v["valid"] and v["错码"] == "PIPE_GHOST", "[戳臂] 抹令 → PIPE_GHOST", str(v["失败"]))
    灯 = c.execute("SELECT 写端态 FROM 管道 WHERE 管道号='pg'").fetchone()["写端态"]
    检查(灯 == "已关", "[戳臂] 关闭灯仍亮但核验否（灯与证据分开）")
    # 世代戳臂：抹戳
    c.execute("UPDATE 管道 SET close_gen='' WHERE 管道号='pg'")
    c.commit()
    v2 = 管.核验管道(c, "pg")
    检查(not v2["valid"] and "close_gen" in " ".join(v2["失败"]), "[戳臂] 抹戳 → 核验否")
    c.close()

    # 事件链臂：抹链尾节点
    c = 新库()
    进程信号收尸.登记进程(c, "51", "w", "1")
    进程信号收尸.登记进程(c, "52", "r", "1")
    管.建管(c, "pc", "52", "51", 管.事件链臂)
    果 = 管.关闭管道(c, "pc")
    c.execute("DELETE FROM 管道事件 WHERE 管道号='pc' AND 事件='close'")
    c.commit()
    v = 管.核验管道(c, "pc")
    检查(not v["valid"] and v["错码"] == "PIPE_GHOST", "[链臂] 缺 close 节点 → PIPE_GHOST", str(v["失败"]))
    灯 = c.execute("SELECT 写端态 FROM 管道 WHERE 管道号='pc'").fetchone()["写端态"]
    检查(灯 == "已关", "[链臂] 灯仍亮、链上缺节点不得宣称已关")
    # 断链：篡改 tail_hash
    c.execute("UPDATE 管道事件 SET tail_hash='deadbeef' WHERE 管道号='pc'")
    c.commit()
    c.execute(
        "INSERT INTO 管道事件(管道号,世代,seq,事件,令号,tail_hash,事件时) "
        "VALUES('pc',1,1,'close',?,'deadbeef',?)",
        (果["令号"], 管.现在()),
    )
    c.commit()
    v2 = 管.核验管道(c, "pc")
    检查(not v2["valid"] and any("断链" in x for x in v2["失败"]), "[链臂] 篡改链尾 → 断链否")
    c.close()


def t_故障注入_整票回滚():
    print("[4] 关闭写到一半：故障注入 → 整票撤回，态回到关前")
    for 点 in 管.故障点.values():
        c = 新库()
        进程信号收尸.登记进程(c, "31", "w", "1")
        进程信号收尸.登记进程(c, "32", "r", "1")
        管.建管(c, "pf", "32", "31", 管.世代戳臂)
        管.装故障("pf", 点)
        raised = False
        try:
            管.关闭管道(c, "pf")
        except 管.管道异常:
            raised = True
        检查(raised, f"[{点}] 关闭抛错失败闭")
        row = c.execute("SELECT * FROM 管道 WHERE 管道号='pf'").fetchone()
        检查(row["写端态"] == "开" and row["令号"] == "" and row["close_gen"] == "",
             f"[{点}] 管道态回到关前")
        n = c.execute("SELECT COUNT(*) n FROM 信号廊 WHERE 令号 LIKE 'pipe-%'").fetchone()["n"]
        检查(n == 0, f"[{点}] 无残留廊令")
        v = 管.核验管道(c, "pf")
        检查(v["valid"] and v["宣称"] == "开", f"[{点}] 核验无假关闭")
        c.close()


def t_令绑管道_邻管不得借():
    print("[5] pipe- 令绑死管道+目标 pid：邻管借用即假")
    c = 新库()
    进程信号收尸.登记进程(c, "71", "w1", "1")
    进程信号收尸.登记进程(c, "72", "r1", "1")
    进程信号收尸.登记进程(c, "73", "r2", "1")
    管.建管(c, "pa", "72", "71")
    管.建管(c, "pb", "73", "71")
    果 = 管.关闭管道(c, "pa")
    # 把 pa 的令挪借给 pb（pb 仍开着，制造漂移）
    c.execute("UPDATE 管道 SET 令号=? WHERE 管道号='pb'", (果["令号"],))
    c.execute("UPDATE 管道 SET 写端态='已关' WHERE 管道号='pb'")
    c.commit()
    v = 管.核验管道(c, "pb")
    检查(not v["valid"] and v["错码"] == "PIPE_GHOST", "邻管借令 → PIPE_GHOST", str(v["失败"]))
    检查(any("漂" in x or "令绑" in x for x in v["失败"]), "失败因指向令漂/绑定不符")
    c.close()


def t_reopen_旧令作废禁复用():
    print("[6] 双端皆关后 reopen：世代前进，旧 pipe- 令作废禁复用")
    c = 新库()
    进程信号收尸.登记进程(c, "81", "w", "1")
    进程信号收尸.登记进程(c, "82", "r", "1")
    管.建管(c, "pr", "82", "81", 管.事件链臂)
    先 = 管.关闭管道(c, "pr", "close", 读端亦关=True)
    # 双端未全关时禁止 reopen 的前置：先建一个读端仍开的管试 reopen
    管.建管(c, "px", "82", "81")
    管.关闭管道(c, "px")
    拒 = False
    try:
        管.重开管道(c, "px")
    except 管.管道异常:
        拒 = True
    检查(拒, "读端仍开禁 reopen")
    # 正规 reopen
    r = 管.重开管道(c, "pr")
    检查(r["世代"] == 2, "reopen 世代 1→2")
    row = c.execute("SELECT * FROM 管道 WHERE 管道号='pr'").fetchone()
    检查(row["写端态"] == "开" and row["读端态"] == "开" and row["令号"] == "",
          "reopen 后双端开、旧令号清空")
    检查(row["close_gen"] == "", "reopen 后旧戳清空")
    # 旧链节点属于世代1，世代2 只有 open 节点
    n1 = c.execute("SELECT COUNT(*) n FROM 管道事件 WHERE 管道号='pr' AND 世代=1 AND 事件='close'").fetchone()["n"]
    n2 = c.execute("SELECT COUNT(*) n FROM 管道事件 WHERE 管道号='pr' AND 世代=2").fetchone()["n"]
    检查(n1 == 1 and n2 == 1, "旧链留世代1、新世代独立起链")
    v = 管.核验管道(c, "pr")
    检查(v["valid"] and v["宣称"] == "开" and v["世代"] == 2, "reopen 后核验 valid")
    c.close()


def t_close_shutdown_同路径():
    print("[7] close 与 shutdown 走同一条关闭路径")
    c = 新库()
    进程信号收尸.登记进程(c, "91", "w", "1")
    进程信号收尸.登记进程(c, "92", "r", "1")
    管.建管(c, "pk", "92", "91")
    果 = 管.关闭管道(c, "pk", "shutdown")
    row = c.execute("SELECT 关闭源,写端态 FROM 管道 WHERE 管道号='pk'").fetchone()
    检查(row["关闭源"] == "shutdown" and row["写端态"] == "已关", "shutdown 走关闭路径落已关")
    检查(果["信号"] == "SIGPIPE" and 果["signo"] == 13, "shutdown 同票投 SIGPIPE")
    坏 = False
    try:
        管.关闭管道(c, "pk", "write")
    except 管.管道异常:
        坏 = True
    检查(坏, "非 close/shutdown 源被拒")
    c.close()


def t_收尸验_不把管道当已收():
    print("[8] 收尸验把关：管道不进收割账/队列，不被当已收僵尸")
    c = 新库()
    进程信号收尸.登记进程(c, "101", "w", "1")
    进程信号收尸.登记进程(c, "102", "r", "1")
    管.建管(c, "pm", "102", "101")
    管.关闭管道(c, "pm")
    v = 进程信号收尸.校验收尸(c)
    检查(v["valid"], "收尸验 valid，管道未污染收割口径")
    检查(v["僵尸数"] == 0 and v["待收数"] == 0, "无管道被当僵尸/待收")
    账 = c.execute("SELECT COUNT(*) n FROM 收尸账").fetchone()["n"]
    检查(账 == 0, "收尸账无管道行")
    # 目标进程真退出后才进僵尸队列，与管道态互不冒充
    进程信号收尸.标记退出(c, "102", 0)
    v2 = 进程信号收尸.校验收尸(c)
    检查(v2["valid"] and v2["僵尸数"] == 1, "目标真退出才入僵尸队列")
    c.close()


def main() -> int:
    for t in (
        t_读端仍开_两臂都须有令,
        t_双端皆关_无令亦真关,
        t_假关闭_抹令撤票,
        t_故障注入_整票回滚,
        t_令绑管道_邻管不得借,
        t_reopen_旧令作废禁复用,
        t_close_shutdown_同路径,
        t_收尸验_不把管道当已收,
    ):
        t()
    print("\n" + "=" * 48)
    if 失败清单:
        print(f"失败 {len(失败清单)} 项：")
        for x in 失败清单:
            print(" -", x)
        return 1
    print("全部断言通过：无假关闭（PIPE_GHOST 口径成立）")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
