"""管道关闭投递 —— 写端关闭与 SIGPIPE 投递同票，杜绝假关闭（PIPE_GHOST）。

正确性钉死：
  管道关闭一旦对外宣称生效（写端态='已关'），目标侧必须有投递证据；
  「已关宣称」与「目标无令」并存即假关闭，校验口 valid=False、错码 PIPE_GHOST。

硬约束（跟关闭提交走，全部包在同一票 BEGIN IMMEDIATE 事务里）：
  1. 关闭写与投递同票：插廊令失败 → 整票回滚，管道态回到关前；
  2. 关闭对目标退出抢锁须失败闭：事务内复查目标态，僵尸/已收 → PIPE_GHOST 拒关；
  3. 关闭写到一半（故障注入）→ 回滚，管道态回到关闭前；
  4. 邻管道不得借用 pipe- 令：廊令绑定管道号 + 目标 pid，漂管即假。

关闭物化互斥（二选一，建管时定臂，核验只吃本管这一条路径）：
  · close_gen_stamp 世代戳臂：关时写管道行 close_gen 并插廊令；
    已关宣称绑定「戳 + 令」，缺令或缺戳 → 整票撤回（核验失败）。
  · pipe_evt_chain 事件链臂：追加关闭链节点（seq+tail_hash），令挂链尾哈希；
    链上缺节点 / 断链 / 令号与链尾不绑定 → 不得宣称已关。
  选错臂或戳与链双写即破互斥。抹戳或链尾后「关闭灯」是否仍亮必须能分开：
  灯（写端态）仍亮而核验按各自路径独立判否。

SIGPIPE：读端仍开且目标活着 → 廊行 signo=13 的 pipe- 令；
双端皆关 / 目标已退 → 无令亦为真关闭（宣称不需要令，但令若在则必须可验）。
"""

from __future__ import annotations

import hashlib
import sqlite3
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone

__all__ = [
    "模块名",
    "世代戳臂",
    "事件链臂",
    "两臂",
    "管道异常",
    "初始化",
    "事务",
    "现在",
    "建管",
    "关闭管道",
    "重开管道",
    "查管道",
    "核验管道",
    "全量核验",
    "复位",
    "装夹具",
    "故障点",
    "装故障",
    "清故障",
]

模块名 = "管道关闭投递"
世代戳臂 = "close_gen_stamp"
事件链臂 = "pipe_evt_chain"
两臂 = (世代戳臂, 事件链臂)

SIGPIPE_号 = 13
令前缀 = "pipe-"

# 故障注入点：关闭事务内、提交前抛错，验证「写到一半回到关前」
故障点 = {
    "插令前": "插令前",
    "落臂后": "落臂后",
}
_注入: dict[str, str] = {}


class 管道异常(Exception):
    def __init__(self, 消息: str, 错码: str = "PIPE_错误"):
        super().__init__(消息)
        self.错码 = 错码


def 现在() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


@contextmanager
def 事务(c: sqlite3.Connection):
    # 与退出抢锁：BEGIN IMMEDIATE 立即拿写锁，全库写事务串行，撞车必有一方失败闭
    c.execute("BEGIN IMMEDIATE")
    try:
        yield
        c.execute("COMMIT")
    except BaseException:
        c.execute("ROLLBACK")
        raise


def _列名(c: sqlite3.Connection, 表: str) -> set[str]:
    return {r["name"] for r in c.execute(f"PRAGMA table_info({表})").fetchall()}


def 初始化(c: sqlite3.Connection) -> None:
    c.execute(
        "CREATE TABLE IF NOT EXISTS 管道 ("
        "管道号 TEXT PRIMARY KEY, "
        "读端态 TEXT NOT NULL DEFAULT '开', "
        "写端态 TEXT NOT NULL DEFAULT '开', "
        "写端进程号 TEXT NOT NULL DEFAULT '', "
        "目标进程号 TEXT NOT NULL DEFAULT '', "
        "臂 TEXT NOT NULL, "
        "令号 TEXT NOT NULL DEFAULT '', "
        "close_gen TEXT NOT NULL DEFAULT '', "
        "世代 INTEGER NOT NULL DEFAULT 1, "
        "关闭源 TEXT NOT NULL DEFAULT '', "
        "创建时 TEXT NOT NULL, "
        "更新时 TEXT NOT NULL)"
    )
    c.execute(
        "CREATE TABLE IF NOT EXISTS 管道事件 ("
        "管道号 TEXT NOT NULL, "
        "世代 INTEGER NOT NULL DEFAULT 1, "
        "seq INTEGER NOT NULL, "
        "事件 TEXT NOT NULL, "
        "令号 TEXT NOT NULL DEFAULT '', "
        "tail_hash TEXT NOT NULL, "
        "事件时 TEXT NOT NULL, "
        "PRIMARY KEY (管道号, 世代, seq))"
    )
    # 信号廊加 signo 列（SIGPIPE=13）；旧库平滑迁移
    if "signo" not in _列名(c, "信号廊"):
        c.execute("ALTER TABLE 信号廊 ADD COLUMN signo INTEGER NOT NULL DEFAULT 0")


def _新令号() -> str:
    return 令前缀 + uuid.uuid4().hex[:12]


def _世代戳(世代: int, 令号: str) -> str:
    """关闭戳与令号绑定：戳由（世代+令号）派生，核验可重算，换令/抹令即对不上。"""
    料 = f"gen|{世代}|{令号 or '无令'}"
    return f"gen-{世代}-" + hashlib.sha256(料.encode("utf-8")).hexdigest()[:12]


def _链哈希(前哈希: str, 管道号: str, 世代: int, seq: int, 事件: str, 令号: str) -> str:
    料 = f"{前哈希}|{管道号}|{世代}|{seq}|{事件}|{令号}"
    return hashlib.sha256(料.encode("utf-8")).hexdigest()


def 建管(
    c: sqlite3.Connection,
    管道号: str,
    目标进程号: str,
    写端进程号: str = "",
    臂: str = 世代戳臂,
) -> dict:
    if 臂 not in 两臂:
        raise 管道异常(f"未知物化臂 {臂}（须为 {两臂[0]} 或 {两臂[1]}）")
    p = c.execute("SELECT 1 FROM 进程树 WHERE 进程号=?", (目标进程号,)).fetchone()
    if p is None:
        raise 管道异常(f"目标进程 {目标进程号} 不在树，管道无处投递")
    旧 = c.execute("SELECT 1 FROM 管道 WHERE 管道号=?", (管道号,)).fetchone()
    if 旧 is not None:
        raise 管道异常(f"管道号 {管道号} 已存在")
    ts = 现在()
    with 事务(c):
        c.execute(
            "INSERT INTO 管道(管道号,读端态,写端态,写端进程号,目标进程号,臂,close_gen,世代,创建时,更新时) "
            "VALUES(?, '开','开', ?,?,? ,'', 1, ?, ?)",
            (管道号, 写端进程号, 目标进程号, 臂, ts, ts),
        )
        if 臂 == 事件链臂:
            h = _链哈希("GENESIS", 管道号, 1, 0, "open", "")
            c.execute(
                "INSERT INTO 管道事件(管道号,世代,seq,事件,令号,tail_hash,事件时) "
                "VALUES(?, 1, 0, 'open', '', ?, ?)",
                (管道号, h, ts),
            )
    return {"ok": True, "管道号": 管道号, "目标进程号": 目标进程号, "臂": 臂}


def 关闭管道(
    c: sqlite3.Connection,
    管道号: str,
    源: str = "close",
    *,
    读端亦关: bool = False,
) -> dict:
    """写端 close / shutdown 同一条关闭路径。同票：写端态、廊令、物化证据。"""
    row = c.execute("SELECT * FROM 管道 WHERE 管道号=?", (管道号,)).fetchone()
    if row is None:
        raise 管道异常(f"管道 {管道号} 不存在")
    if row["写端态"] == "已关":
        raise 管道异常(f"管道 {管道号} 写端已关，不可重复关闭")
    if 源 not in ("close", "shutdown"):
        raise 管道异常("关闭源只认 close / shutdown")

    ts = 现在()
    令号 = ""
    try:
        with 事务(c):
            # 抢锁后复查：目标在关管途中退出 → 失败闭，不宣称关闭
            t = c.execute(
                "SELECT 态 FROM 进程树 WHERE 进程号=?", (row["目标进程号"],)
            ).fetchone()
            if t is None or t["态"] in ("僵尸", "已收"):
                raise 管道异常(
                    f"目标 {row['目标进程号']} 态={t['态'] if t else '不在树'}，关闭抢锁失败闭",
                    错码="PIPE_GHOST",
                )

            读端仍开 = (not 读端亦关) and row["读端态"] == "开"
            if 读端仍开:
                # 同票插廊令：pipe- 令绑死管道号 + 目标 pid，signo=13 (SIGPIPE)
                令号 = _新令号()
                if _注入.get(管道号) == 故障点["插令前"]:
                    raise 管道异常("故障注入：插令前中断（验整票撤回）")
                c.execute(
                    "INSERT INTO 信号廊(令号,目标进程号,信号名,状态,投递时,说明,signo) "
                    "VALUES(?,?, 'SIGPIPE','已投递', ?, ?, ?)",
                    (令号, row["目标进程号"], ts, f"{管道号} 写端{源}触发", SIGPIPE_号),
                )

            # 物化（互斥：只走本管选定的一条臂，绝不戳链双写）
            if row["臂"] == 世代戳臂:
                close_gen = _世代戳(row["世代"], 令号)
                c.execute(
                    "UPDATE 管道 SET 写端态='已关', 读端态=?, 令号=?, close_gen=?, "
                    "关闭源=?, 更新时=? WHERE 管道号=?",
                    ("已关" if 读端亦关 else "开", 令号, close_gen, 源, ts, 管道号),
                )
            else:
                seq = c.execute(
                    "SELECT COALESCE(MAX(seq), 0) + 1 AS n FROM 管道事件 "
                    "WHERE 管道号=? AND 世代=?",
                    (管道号, row["世代"]),
                ).fetchone()["n"]
                前 = c.execute(
                    "SELECT tail_hash FROM 管道事件 WHERE 管道号=? AND 世代=? "
                    "ORDER BY seq DESC LIMIT 1",
                    (管道号, row["世代"]),
                ).fetchone()
                前哈希 = 前["tail_hash"] if 前 else "GENESIS"
                h = _链哈希(前哈希, 管道号, row["世代"], seq, "close", 令号)
                c.execute(
                    "INSERT INTO 管道事件(管道号,世代,seq,事件,令号,tail_hash,事件时) "
                    "VALUES(?,?,?, 'close', ?, ?, ?)",
                    (管道号, row["世代"], seq, 令号, h, ts),
                )
                c.execute(
                    "UPDATE 管道 SET 写端态='已关', 读端态=?, 令号=?, 关闭源=?, 更新时=? "
                    "WHERE 管道号=?",
                    ("已关" if 读端亦关 else "开", 令号, 源, ts, 管道号),
                )

            if _注入.get(管道号) == 故障点["落臂后"]:
                raise 管道异常("故障注入：落臂后提交前中断（验回到关前）")
    except 管道异常:
        _注入.pop(管道号, None)
        raise
    _注入.pop(管道号, None)

    return {
        "ok": True,
        "管道号": 管道号,
        "宣称": "已关",
        "令号": 令号,
        "信号": "SIGPIPE" if 令号 else "",
        "signo": SIGPIPE_号 if 令号 else 0,
        "臂": row["臂"],
        "关闭源": 源,
        "读端态": "已关" if 读端亦关 else "开",
    }


def 重开管道(c: sqlite3.Connection, 管道号: str) -> dict:
    """双端皆关后 reopen：世代 +1，旧 pipe- 令全部作废，旧戳/旧链不得复用。"""
    row = c.execute("SELECT * FROM 管道 WHERE 管道号=?", (管道号,)).fetchone()
    if row is None:
        raise 管道异常(f"管道 {管道号} 不存在")
    if not (row["写端态"] == "已关" and row["读端态"] == "已关"):
        raise 管道异常("仅双端皆关后允许 reopen")
    ts = 现在()
    新世代 = row["世代"] + 1
    with 事务(c):
        # 旧令作废：只作废挂在本管道名下的历史 pipe- 令（说明带管道号绑定），
        # 不得误伤同目标其他在途管道；reopen 后旧令不得再作投递证据
        c.execute(
            "UPDATE 信号廊 SET 状态='作废', 说明=说明||? "
            "WHERE 令号 LIKE ? AND 说明 LIKE ?",
            (f" | reopen 世代{新世代}作废", 令前缀 + "%", f"{管道号} %"),
        )
        c.execute(
            "UPDATE 管道 SET 读端态='开', 写端态='开', 令号='', close_gen='', "
            "世代=?, 关闭源='', 更新时=? WHERE 管道号=?",
            (新世代, ts, 管道号),
        )
        if row["臂"] == 事件链臂:
            h = _链哈希("GENESIS", 管道号, 新世代, 0, "open", "")
            c.execute(
                "INSERT INTO 管道事件(管道号,世代,seq,事件,令号,tail_hash,事件时) "
                "VALUES(?, ?, 0, 'open', '', ?, ?)",
                (管道号, 新世代, h, ts),
            )
    return {"ok": True, "管道号": 管道号, "世代": 新世代}


def 查管道(c: sqlite3.Connection, 管道号: str) -> dict:
    row = c.execute("SELECT * FROM 管道 WHERE 管道号=?", (管道号,)).fetchone()
    if row is None:
        raise 管道异常(f"管道 {管道号} 不存在")
    v = 核验管道(c, 管道号)
    return v


def _令可验(c: sqlite3.Connection, 令号: str, 管道号: str, 目标pid: str) -> tuple[bool, str]:
    """廊令必须：存在、在途已投递（非作废）、绑死本管道本目标、signo=13。"""
    if not 令号:
        return False, "无廊令"
    s = c.execute("SELECT * FROM 信号廊 WHERE 令号=?", (令号,)).fetchone()
    if s is None:
        return False, f"廊令 {令号} 不存在（目标无令）"
    if s["状态"] != "已投递":
        return False, f"廊令状态={s['状态']}，非在途证据"
    if s["signo"] != SIGPIPE_号 or s["信号名"] != "SIGPIPE":
        return False, f"廊令 signo={s['signo']} 非 SIGPIPE(13)"
    if str(s["目标进程号"]) != str(目标pid):
        return False, f"令绑目标 {s['目标进程号']} ≠ 管道目标 {目标pid}（令漂）"
    if not str(令号).startswith(令前缀):
        return False, "非 pipe- 令，邻管道借用即破"
    return True, ""


def 核验管道(c: sqlite3.Connection, 管道号: str) -> dict:
    """校验口：回管道号、宣称、令号、证据形态、valid。核证只吃本管一条路径。"""
    row = c.execute("SELECT * FROM 管道 WHERE 管道号=?", (管道号,)).fetchone()
    if row is None:
        raise 管道异常(f"管道 {管道号} 不存在")

    宣称 = "已关" if row["写端态"] == "已关" else "开"
    读端仍开 = row["读端态"] == "开"
    需要令 = 宣称 == "已关" and 读端仍开
    证据形态 = "世代戳" if row["臂"] == 世代戳臂 else "事件链"

    失败: list[str] = []
    if 宣称 == "已关":
        # 1) 投递证据（仅读端仍开时才必须有 SIGPIPE 令）
        if 需要令:
            ok, 因 = _令可验(c, row["令号"], 管道号, row["目标进程号"])
            if not ok:
                失败.append(因)

        # 2) 物化证据 —— 互斥：只认本管选定的臂，另一条路径完全不参与核证
        if row["臂"] == 世代戳臂:
            if not row["close_gen"]:
                失败.append("世代戳臂：close_gen 戳被抹，已关宣称无戳")
            elif row["close_gen"] != _世代戳(row["世代"], row["令号"]):
                失败.append("世代戳臂：关闭戳与令号不绑定（换令/抹令即对不上），整票撤回")
            if not row["令号"] and 需要令:
                失败.append("世代戳臂：宣称绑戳加令，缺令整票撤回")
        else:
            节点 = c.execute(
                "SELECT * FROM 管道事件 WHERE 管道号=? AND 世代=? AND 事件='close' "
                "ORDER BY seq DESC LIMIT 1",
                (管道号, row["世代"]),
            ).fetchone()
            if 节点 is None:
                失败.append("事件链臂：链上缺 close 节点，不得宣称已关")
            else:
                if 节点["令号"] != row["令号"]:
                    失败.append("事件链臂：链尾令号与管道令号不绑定")
                # 重算链尾哈希，验链完整性（抹尾/篡改即断）
                前 = c.execute(
                    "SELECT tail_hash FROM 管道事件 WHERE 管道号=? AND 世代=? AND seq<? "
                    "ORDER BY seq DESC LIMIT 1",
                    (管道号, row["世代"], 节点["seq"]),
                ).fetchone()
                前哈希 = 前["tail_hash"] if 前 else "GENESIS"
                期望 = _链哈希(
                    前哈希, 管道号, row["世代"], 节点["seq"], 节点["事件"], 节点["令号"]
                )
                if 期望 != 节点["tail_hash"]:
                    失败.append("事件链臂：tail_hash 断链，链尾被抹或篡改")
                if 需要令 and not 节点["令号"]:
                    失败.append("事件链臂：读端仍开却无令挂链尾")

    valid = len(失败) == 0
    if not valid and 宣称 == "已关":
        错码 = "PIPE_GHOST"
    else:
        错码 = ""

    链尾 = c.execute(
        "SELECT seq, tail_hash FROM 管道事件 WHERE 管道号=? AND 世代=? "
        "ORDER BY seq DESC LIMIT 1",
        (管道号, row["世代"]),
    ).fetchone()

    return {
        "管道号": 管道号,
        "目标进程号": row["目标进程号"],
        "臂": row["臂"],
        "宣称": 宣称,
        "写端态": row["写端态"],
        "读端态": row["读端态"],
        "令号": row["令号"],
        "signo": SIGPIPE_号 if row["令号"] else 0,
        "证据形态": 证据形态,
        "close_gen": row["close_gen"],
        "世代": row["世代"],
        "链seq": 链尾["seq"] if 链尾 else 0,
        "链尾hash": 链尾["tail_hash"] if 链尾 else "",
        "需SIGPIPE": 需要令,
        "valid": valid,
        "错码": 错码,
        "失败": 失败,
    }


def 全量核验(c: sqlite3.Connection) -> dict:
    管道号s = [r["管道号"] for r in c.execute("SELECT 管道号 FROM 管道 ORDER BY 管道号")]
    明细 = [核验管道(c, p) for p in 管道号s]
    幽灵 = [
        {"管道号": v["管道号"], "宣称": v["宣称"], "令号": v["令号"], "失败": v["失败"]}
        for v in 明细
        if not v["valid"]
    ]
    return {
        "valid": len(幽灵) == 0,
        "错码": "PIPE_GHOST" if 幽灵 else "",
        "管道数": len(明细),
        "假关闭": 幽灵,
        "世代戳臂数": sum(1 for v in 明细 if v["臂"] == 世代戳臂),
        "事件链臂数": sum(1 for v in 明细 if v["臂"] == 事件链臂),
    }


def 复位(c: sqlite3.Connection) -> dict:
    初始化(c)
    c.execute("DELETE FROM 管道事件")
    c.execute("DELETE FROM 管道")
    _注入.clear()
    return {"ok": True}


def 装故障(管道号: str, 点: str) -> None:
    if 点 not in 故障点.values():
        raise 管道异常(f"未知故障点 {点}")
    _注入[管道号] = 点


def 清故障(管道号: str | None = None) -> None:
    if 管道号 is None:
        _注入.clear()
    else:
        _注入.pop(管道号, None)


def 装夹具(c: sqlite3.Connection, 夹具: dict) -> dict:
    """按 fixtures/08-pipe-close-deliver 下的 JSON 声明造场景并执行动作。

    每次装载走完整演示复位（进程树/信号廊/管道同清），保证同套夹具可重复装载。
    """
    from app.modules import 进程信号收尸

    进程信号收尸.演示复位(c)
    造 = []
    for p in 夹具.get("进程", []):
        进程信号收尸.登记进程(c, str(p["进程号"]), p.get("名", "fixture"), str(p.get("父进程号", "1")))
        造.append(p["进程号"])
    for p in 夹具.get("管道", []):
        建管(c, str(p["管道号"]), str(p["目标进程号"]), str(p.get("写端进程号", "")), p["臂"])
    果 = []
    for a in 夹具.get("动作", []):
        kind = a["动作"]
        if kind == "关闭写端":
            果.append(
                关闭管道(
                    c,
                    str(a["管道号"]),
                    源=a.get("源", "close"),
                    读端亦关=bool(a.get("读端亦关", False)),
                )
            )
        elif kind == "标记退出":
            果.append(进程信号收尸.标记退出(c, str(a["进程号"]), int(a.get("退出码", 0))))
        elif kind == "收割":
            果.append(进程信号收尸.收割僵尸(c, str(a["进程号"])))
        elif kind == "重开":
            果.append(重开管道(c, str(a["管道号"])))
    return {"ok": True, "进程": 造, "动作结果": 果, "核验": 全量核验(c)}
