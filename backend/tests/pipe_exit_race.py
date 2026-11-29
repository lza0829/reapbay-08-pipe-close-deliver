#!/usr/bin/env python3
"""pipe_exit_race.py —— 写端关闭与目标进程退出撞车。

两条事务（关闭管道 / 目标标记退出）经 BEGIN IMMEDIATE 抢同一把写锁串行：
  · 关闭先到：SIGPIPE 令同票落，目标仍活着；
  · 退出先到：关闭在事务内复查到僵尸/已收 → 失败闭（PIPE_GHOST），绝不假关闭。
无论谁赢，不变量：不存在「写端已关宣称 + 目标无在途 SIGPIPE 令」的假关闭，
且收尸验队列与进程态始终同票。多轮撞车放大调度交错。
"""

from __future__ import annotations

import os
import sys
import tempfile
import threading

os.environ.setdefault("数据目录", tempfile.mkdtemp(prefix="reapbay-pipe-race-"))
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from app import seed  # noqa: E402
from app.db import 连接  # noqa: E402
from app.modules import 进程信号收尸, 管道关闭投递 as 管  # noqa: E402

轮数 = 25


def _复位造景(管道号: str, 目标: str, 臂: str) -> None:
    c = 连接()
    进程信号收尸.演示复位(c)
    进程信号收尸.登记进程(c, "201", "writer", "1")
    进程信号收尸.登记进程(c, 目标, "reader", "1")
    管.建管(c, 管道号, 目标, "201", 臂)
    c.close()


def 跑一轮(管道号: str, 目标: str, 臂: str) -> dict:
    _复位造景(管道号, 目标, 臂)
    闸 = threading.Barrier(2)
    结局 = {"关闭": None, "退出": None, "关闭错": None, "退出错": None}

    def 关方():
        c = 连接()
        闸.wait()
        try:
            结局["关闭"] = 管.关闭管道(c, 管道号, "close")
        except 管.管道异常 as e:
            结局["关闭错"] = e.错码
        finally:
            c.close()

    def 退方():
        c = 连接()
        闸.wait()
        try:
            结局["退出"] = 进程信号收尸.标记退出(c, 目标, 0)
        except 进程信号收尸.收尸异常 as e:
            结局["退出错"] = str(e)
        finally:
            c.close()

    t1 = threading.Thread(target=关方)
    t2 = threading.Thread(target=退方)
    t1.start(); t2.start()
    t1.join(); t2.join()
    return 结局


def main() -> int:
    seed.初始化库()
    失败: list[str] = []
    统计 = {"关闭先到": 0, "退出先到": 0}

    for i in range(轮数):
        for 臂 in 管.两臂:
            管道号 = f"race-{臂[:2]}-{i}"
            目标 = "202"
            局 = 跑一轮(管道号, 目标, 臂)
            c = 连接()
            row = c.execute("SELECT * FROM 管道 WHERE 管道号=?", (管道号,)).fetchone()
            v = 管.核验管道(c, 管道号)
            收尸 = 进程信号收尸.校验收尸(c)
            在途令 = c.execute(
                "SELECT COUNT(*) n FROM 信号廊 WHERE 目标进程号=? AND 信号名='SIGPIPE' "
                "AND 状态='已投递' AND signo=13",
                (目标,),
            ).fetchone()["n"]
            目标态 = c.execute("SELECT 态 FROM 进程树 WHERE 进程号=?", (目标,)).fetchone()["态"]
            c.close()

            # 不变量 1：收尸口径永远自洽
            if not 收尸["valid"]:
                失败.append(f"轮{i}[{臂}] 收尸验失谐：{收尸}")
            # 不变量 2：核验永远不报假关闭（要么真关且有令/无令合规，要么没关成）
            if not v["valid"]:
                失败.append(f"轮{i}[{臂}] 管道核验 PIPE_GHOST：{v['失败']}")

            if 局["关闭"] is not None:
                统计["关闭先到"] += 1
                # 关闭赢：关闭票提交时目标活着 → 同票 SIGPIPE 必在；
                # 锁串行下退出方随后拿锁仍可能成功（目标后变僵尸），属合法时序，
                # 只要关闭那一刻证据同票即真关闭。
                if row["写端态"] != "已关" or 在途令 != 1:
                    失败.append(
                        f"轮{i}[{臂}] 关闭先到但证据不全：态={row['写端态']} 令={在途令}"
                    )
                if not v["valid"]:
                    失败.append(f"轮{i}[{臂}] 关闭先到却核验不过：{v['失败']}")
            else:
                统计["退出先到"] += 1
                # 退出赢：关闭必须失败闭，且错码 PIPE_GHOST，管道灯不得亮
                if 局["关闭错"] != "PIPE_GHOST":
                    失败.append(f"轮{i}[{臂}] 退出先到但关闭错码={局['关闭错']}（应 PIPE_GHOST）")
                if row["写端态"] != "开":
                    失败.append(f"轮{i}[{臂}] 关闭失败但写端灯={row['写端态']}（假关闭）")
                if 在途令 != 0:
                    失败.append(f"轮{i}[{臂}] 关闭失败却残留 SIGPIPE 令 {在途令} 条")
                if 局["退出"] is None:
                    失败.append(f"轮{i}[{臂}] 退出方先抢锁却未成功：{局['退出错']}")

    print(f"撞车 {轮数} 轮 × {len(管.两臂)} 臂 = {轮数 * len(管.两臂)} 次")
    print(f"  关闭先到 {统计['关闭先到']} 次 / 退出先到 {统计['退出先到']} 次")
    if 失败:
        print(f"失败 {len(失败)} 项：")
        for x in 失败[:20]:
            print(" -", x)
        return 1
    # 两种结局都应被调度覆盖到（锁竞争确实发生）
    if 统计["关闭先到"] == 0 or 统计["退出先到"] == 0:
        print("警告：未观察到两种抢锁结局，撞车覆盖不充分（不变量仍成立）")
    print("全部撞车轮次无假关闭：关闭/退出抢锁失败闭成立")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
