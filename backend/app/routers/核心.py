import json
from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

from app.db import 连接, 预置目录
from app.modules import 进程信号收尸, 管道关闭投递
from app.seed import 现在

api = APIRouter()


def 行(r):
    return dict(r) if r is not None else None


@api.get("/健康")
def 健康():
    return {"ok": True, "服务": "收尸湾"}


@api.get("/总览")
def 总览():
    c = 连接()
    try:
        return 进程信号收尸.总览(c)
    finally:
        c.close()


@api.get("/空桩")
def 空桩列表():
    c = 连接()
    rows = [行(r) for r in c.execute("SELECT * FROM 空桩 ORDER BY 名").fetchall()]
    c.close()
    return rows


@api.get("/进程树")
def 列进程():
    c = 连接()
    rows = [行(r) for r in c.execute("SELECT * FROM 进程树 ORDER BY 入树时, 进程号").fetchall()]
    c.close()
    return rows


class 进程入(BaseModel):
    进程号: str
    名: str
    父进程号: str = "1"


@api.post("/进程树")
def 写进程(body: 进程入):
    c = 连接()
    try:
        return 进程信号收尸.登记进程(c, body.进程号, body.名, body.父进程号)
    except 进程信号收尸.收尸异常 as e:
        raise HTTPException(409, str(e)) from e
    finally:
        c.close()


@api.get("/信号廊")
def 列信号():
    c = 连接()
    rows = [行(r) for r in c.execute("SELECT * FROM 信号廊 ORDER BY 投递时 DESC").fetchall()]
    c.close()
    return rows


class 信号入(BaseModel):
    目标进程号: str
    信号名: str = "SIGTERM"


@api.post("/信号廊/投递")
def 投递(body: 信号入):
    c = 连接()
    try:
        return 进程信号收尸.投递信号(c, body.目标进程号, body.信号名)
    except 进程信号收尸.收尸异常 as e:
        raise HTTPException(409, str(e)) from e
    finally:
        c.close()


class 掩码入(BaseModel):
    进程号: str
    信号掩码: str = ""


@api.post("/进程树/掩码")
def 设掩码(body: 掩码入):
    c = 连接()
    p = c.execute("SELECT 1 FROM 进程树 WHERE 进程号=?", (body.进程号,)).fetchone()
    if not p:
        c.close()
        raise HTTPException(404, "进程不存在")
    c.execute(
        "UPDATE 进程树 SET 信号掩码=?, 更新时=? WHERE 进程号=?",
        (body.信号掩码, 现在(), body.进程号),
    )
    c.commit()
    c.close()
    return {"ok": True, "进程号": body.进程号, "信号掩码": body.信号掩码}


@api.get("/退出账")
def 列退出():
    c = 连接()
    rows = [行(r) for r in c.execute("SELECT * FROM 退出账 ORDER BY 退出时 DESC").fetchall()]
    c.close()
    return rows


class 退出入(BaseModel):
    进程号: str
    退出码: int = 0


@api.post("/退出账/标记")
def 标记退出(body: 退出入):
    c = 连接()
    try:
        return 进程信号收尸.标记退出(c, body.进程号, body.退出码)
    except 进程信号收尸.收尸异常 as e:
        raise HTTPException(409, str(e)) from e
    finally:
        c.close()


@api.get("/收尸账")
def 列收尸():
    c = 连接()
    rows = [行(r) for r in c.execute("SELECT * FROM 收尸账 ORDER BY 收割时 DESC").fetchall()]
    c.close()
    return rows


@api.get("/收割队列")
def 列队列():
    c = 连接()
    rows = [行(r) for r in c.execute("SELECT * FROM 收割队列 ORDER BY 编号").fetchall()]
    c.close()
    return rows


class 收割入(BaseModel):
    僵尸进程号: str
    收割方: str | None = None


@api.post("/收尸账/收割")
def 收割(body: 收割入):
    c = 连接()
    try:
        return 进程信号收尸.收割僵尸(c, body.僵尸进程号, body.收割方)
    except 进程信号收尸.收尸异常 as e:
        raise HTTPException(409, str(e)) from e
    finally:
        c.close()


@api.get("/收尸验")
def 收尸验(进程号: str | None = None):
    c = 连接()
    try:
        return 进程信号收尸.校验收尸(c, 进程号)
    finally:
        c.close()


@api.post("/演示/复位")
def 演示复位():
    c = 连接()
    try:
        return 进程信号收尸.演示复位(c)
    finally:
        c.close()


@api.post("/演示/父子退出")
def 演示父子():
    c = 连接()
    try:
        进程信号收尸.演示复位(c)
        进程信号收尸.登记进程(c, "100", "父演示", "1")
        进程信号收尸.登记进程(c, "101", "子演示", "100")
        进程信号收尸.投递信号(c, "100", "SIGTERM")
        ex = 进程信号收尸.标记退出(c, "100", 15)
        child = 行(c.execute("SELECT * FROM 进程树 WHERE 进程号='101'").fetchone())
        return {"退出": ex, "子进程": child, "校验": 进程信号收尸.校验收尸(c)}
    except 进程信号收尸.收尸异常 as e:
        raise HTTPException(409, str(e)) from e
    finally:
        c.close()


@api.post("/演示/收割")
def 演示收割():
    c = 连接()
    try:
        z = c.execute("SELECT 进程号 FROM 进程树 WHERE 态='僵尸' ORDER BY 进程号 LIMIT 1").fetchone()
        if not z:
            进程信号收尸.演示复位(c)
            进程信号收尸.登记进程(c, "200", "待收演示", "1")
            进程信号收尸.标记退出(c, "200", 0)
            zpid = "200"
        else:
            zpid = z["进程号"]
        return 进程信号收尸.收割僵尸(c, zpid)
    except 进程信号收尸.收尸异常 as e:
        raise HTTPException(409, str(e)) from e
    finally:
        c.close()


# ============ 管道关闭投递 ============

def _管错(e: 管道关闭投递.管道异常) -> HTTPException:
    return HTTPException(409, {"错码": e.错码, "消息": str(e)})


class 建管入(BaseModel):
    管道号: str
    目标进程号: str
    写端进程号: str = ""
    臂: str = 管道关闭投递.世代戳臂


class 关管入(BaseModel):
    管道号: str
    源: str = "close"  # close / shutdown 同一条关闭路径
    读端亦关: bool = False


@api.get("/管道")
def 列管道():
    c = 连接()
    try:
        ids = [r["管道号"] for r in c.execute("SELECT 管道号 FROM 管道 ORDER BY 管道号")]
        return [管道关闭投递.核验管道(c, p) for p in ids]
    finally:
        c.close()


@api.post("/管道")
def 建管口(body: 建管入):
    c = 连接()
    try:
        return 管道关闭投递.建管(c, body.管道号, body.目标进程号, body.写端进程号, body.臂)
    except 管道关闭投递.管道异常 as e:
        raise _管错(e) from e
    finally:
        c.close()


@api.post("/管道/关闭")
def 关管口(body: 关管入):
    c = 连接()
    try:
        return 管道关闭投递.关闭管道(c, body.管道号, body.源, 读端亦关=body.读端亦关)
    except 管道关闭投递.管道异常 as e:
        raise _管错(e) from e
    finally:
        c.close()


@api.post("/管道/重开")
def 重开口(body: 关管入):
    c = 连接()
    try:
        return 管道关闭投递.重开管道(c, body.管道号)
    except 管道关闭投递.管道异常 as e:
        raise _管错(e) from e
    finally:
        c.close()


@api.get("/pipe/close/{pipe}")
def 管道关闭查询(pipe: str):
    """指定查询口：回管道号、宣称、令号、证据形态、valid（错码 PIPE_GHOST）。"""
    c = 连接()
    try:
        return 管道关闭投递.核验管道(c, pipe)
    except 管道关闭投递.管道异常 as e:
        raise _管错(e) from e
    finally:
        c.close()


@api.get("/管道核验")
def 管道核验口():
    c = 连接()
    try:
        return 管道关闭投递.全量核验(c)
    finally:
        c.close()


@api.get("/管道事件/{pipe}")
def 管道事件口(pipe: str):
    c = 连接()
    try:
        rows = [
            行(r)
            for r in c.execute(
                "SELECT * FROM 管道事件 WHERE 管道号=? ORDER BY 世代, seq", (pipe,)
            ).fetchall()
        ]
        return rows
    finally:
        c.close()


class 故障入(BaseModel):
    管道号: str
    点: str  # 插令前 / 落臂后


@api.post("/管道/故障")
def 故障口(body: 故障入):
    try:
        管道关闭投递.装故障(body.管道号, body.点)
    except 管道关闭投递.管道异常 as e:
        raise _管错(e) from e
    return {"ok": True, "管道号": body.管道号, "故障点": body.点}


@api.post("/管道/清故障")
def 清故障口(body: 故障入 | None = None):
    管道关闭投递.清故障(body.管道号 if body else None)
    return {"ok": True}


@api.post("/管道/夹具/{name:path}")
@api.post("/pipe/fixture/{name:path}")
def 夹具口(name: str):
    """从 fixtures/08-pipe-close-deliver/{name}.json 装载预置场景（支持臂子目录）。

    路径参数名用 ASCII：Starlette 以参数名构造正则命名分组，中文名会使路由失配 404。
    """
    根 = (预置目录 / "08-pipe-close-deliver").resolve()
    p = (根 / f"{name}.json").resolve()
    if 根 not in p.parents or not p.exists():
        raise HTTPException(404, f"夹具 {name} 不存在")
    with p.open(encoding="utf-8") as f:
        夹具 = json.load(f)
    c = 连接()
    try:
        return 管道关闭投递.装夹具(c, 夹具)
    except 管道关闭投递.管道异常 as e:
        raise _管错(e) from e
    except 进程信号收尸.收尸异常 as e:
        raise HTTPException(409, {"错码": "PIPE_夹具", "消息": str(e)}) from e
    finally:
        c.close()
