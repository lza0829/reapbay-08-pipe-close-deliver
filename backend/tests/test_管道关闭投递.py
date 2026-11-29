import json
import os
import tempfile
import unittest
from pathlib import Path

os.environ["数据目录"] = tempfile.mkdtemp(prefix="reapbay-pipe-test-")
# 指向仓库内真实夹具目录
os.environ["预置目录"] = str(Path(__file__).resolve().parent.parent.parent / "fixtures")

from fastapi.testclient import TestClient  # noqa: E402

from app import seed  # noqa: E402
from app.db import 连接, 预置目录  # noqa: E402
from app.main import app  # noqa: E402
from app.modules import 进程信号收尸, 管道关闭投递 as 管  # noqa: E402


class 管道核心T(unittest.TestCase):
    def setUp(self):
        seed.初始化库()
        c = 连接()
        进程信号收尸.演示复位(c)
        管.复位(c)
        c.commit()
        c.close()

    def _造(self, pid="32", 臂=管.世代戳臂, 管号="p"):
        c = 连接()
        if not c.execute("SELECT 1 FROM 进程树 WHERE 进程号='31'").fetchone():
            进程信号收尸.登记进程(c, "31", "w", "1")
        if not c.execute("SELECT 1 FROM 进程树 WHERE 进程号=?", (pid,)).fetchone():
            进程信号收尸.登记进程(c, pid, "r", "1")
        管.建管(c, 管号, pid, "31", 臂)
        c.close()
        return 管号, pid

    def test_世代戳臂_同票令与戳(self):
        管号, pid = self._造(臂=管.世代戳臂)
        c = 连接()
        果 = 管.关闭管道(c, 管号)
        self.assertTrue(果["令号"].startswith("pipe-"))
        self.assertEqual(果["signo"], 13)
        v = 管.核验管道(c, 管号)
        self.assertTrue(v["valid"])
        self.assertTrue(v["close_gen"].startswith("gen-1-"))
        self.assertEqual(v["证据形态"], "世代戳")
        c.close()

    def test_事件链臂_链尾哈希(self):
        管号, pid = self._造(臂=管.事件链臂)
        c = 连接()
        果 = 管.关闭管道(c, 管号)
        v = 管.核验管道(c, 管号)
        self.assertTrue(v["valid"], v["失败"])
        self.assertEqual(v["证据形态"], "事件链")
        self.assertGreaterEqual(len(v["链尾hash"]), 32)
        节点 = c.execute(
            "SELECT * FROM 管道事件 WHERE 管道号=? AND 事件='close'", (管号,)
        ).fetchone()
        self.assertEqual(节点["令号"], 果["令号"])
        c.close()

    def test_物化互斥_不双写(self):
        for 臂 in 管.两臂:
            管号, _ = self._造(臂=臂, 管号="px-" + 臂[:2])
            c = 连接()
            管.关闭管道(c, 管号)
            row = c.execute("SELECT * FROM 管道 WHERE 管道号=?", (管号,)).fetchone()
            链 = c.execute("SELECT COUNT(*) n FROM 管道事件 WHERE 管道号=?", (管号,)).fetchone()["n"]
            if 臂 == 管.世代戳臂:
                self.assertTrue(row["close_gen"])
                # 戳臂只有 open 前不写任何事件链行
                self.assertEqual(链, 0)
            else:
                self.assertFalse(row["close_gen"])
                self.assertGreaterEqual(链, 2)
            c.close()

    def test_退出抢锁_失败闭(self):
        管号, pid = self._造()
        c = 连接()
        进程信号收尸.标记退出(c, pid, 0)
        with self.assertRaises(管.管道异常) as cm:
            管.关闭管道(c, 管号)
        self.assertEqual(cm.exception.错码, "PIPE_GHOST")
        row = c.execute("SELECT 写端态,令号 FROM 管道 WHERE 管道号=?", (管号,)).fetchone()
        self.assertEqual(row["写端态"], "开")
        self.assertEqual(row["令号"], "")
        c.close()

    def test_戳与令绑定_换令即否(self):
        管号, pid = self._造(臂=管.世代戳臂, 管号="pbind")
        c = 连接()
        管.关闭管道(c, 管号)
        # 伪造一个别的 pipe- 令挂上去（令漂/换令），戳必须对不上
        c.execute(
            "INSERT INTO 信号廊(令号,目标进程号,信号名,状态,投递时,说明,signo) "
            "VALUES('pipe-forged', ?, 'SIGPIPE','已投递', ?, 'pbind 伪造', 13)",
            (pid, 管.现在()),
        )
        c.execute("UPDATE 管道 SET 令号='pipe-forged' WHERE 管道号=?", (管号,))
        c.commit()
        v = 管.核验管道(c, 管号)
        self.assertFalse(v["valid"])
        self.assertEqual(v["错码"], "PIPE_GHOST")
        self.assertTrue(any("不绑定" in x for x in v["失败"]))
        c.close()


class 夹具T(unittest.TestCase):
    def setUp(self):
        seed.初始化库()

    def test_四套预置夹具(self):
        for 臂 in ("close_gen_stamp", "pipe_evt_chain"):
            for 景 in ("pipe_ro_open", "pipe_both_closed"):
                p = 预置目录 / "08-pipe-close-deliver" / 臂 / f"{景}.json"
                self.assertTrue(p.exists(), p)
                c = 连接()
                夹具 = json.loads(p.read_text(encoding="utf-8"))
                果 = 管.装夹具(c, 夹具)
                self.assertTrue(果["核验"]["valid"], 果["核验"])
                管号 = 夹具["管道"][0]["管道号"]
                v = 管.核验管道(c, 管号)
                if 景 == "pipe_ro_open":
                    self.assertTrue(v["需SIGPIPE"])
                    self.assertTrue(v["令号"].startswith("pipe-"))
                    self.assertEqual(v["signo"], 13)
                else:
                    self.assertFalse(v["需SIGPIPE"])
                    self.assertEqual(v["令号"], "")
                c.close()

    def test_同套夹具可重复装载(self):
        p = 预置目录 / "08-pipe-close-deliver" / "close_gen_stamp" / "pipe_ro_open.json"
        夹具 = json.loads(p.read_text(encoding="utf-8"))
        c = 连接()
        管.装夹具(c, 夹具)
        再 = 管.装夹具(c, 夹具)  # 不复位会撞「进程号已在树」
        self.assertTrue(再["核验"]["valid"])
        self.assertEqual(再["核验"]["管道数"], 1)
        c.close()


class 接口T(unittest.TestCase):
    def setUp(self):
        seed.初始化库()
        c = 连接()
        进程信号收尸.演示复位(c)
        进程信号收尸.登记进程(c, "931", "w", "1")
        进程信号收尸.登记进程(c, "932", "r", "1")
        c.close()
        self.cli = TestClient(app)

    def test_关闭查询口_与假关闭错码(self):
        r = self.cli.post("/管道", json={"管道号": "papi", "目标进程号": "932", "写端进程号": "931"})
        self.assertEqual(r.status_code, 200, r.text)
        r = self.cli.post("/管道/关闭", json={"管道号": "papi", "源": "close"})
        self.assertEqual(r.status_code, 200, r.text)
        令 = r.json()["令号"]
        # 指定查询口 /pipe/close/{pipe}
        r = self.cli.get("/pipe/close/papi")
        self.assertEqual(r.status_code, 200)
        body = r.json()
        self.assertEqual(body["管道号"], "papi")
        self.assertEqual(body["宣称"], "已关")
        self.assertEqual(body["令号"], 令)
        self.assertIn(body["证据形态"], ("世代戳", "事件链"))
        self.assertTrue(body["valid"])
        # 抹令 → PIPE_GHOST
        c = 连接()
        c.execute("DELETE FROM 信号廊 WHERE 令号=?", (令,))
        c.commit()
        c.close()
        r = self.cli.get("/pipe/close/papi")
        self.assertEqual(r.status_code, 200)
        self.assertFalse(r.json()["valid"])
        self.assertEqual(r.json()["错码"], "PIPE_GHOST")

    def test_夹具接口_子目录(self):
        r = self.cli.post("/pipe/fixture/close_gen_stamp/pipe_ro_open")
        self.assertEqual(r.status_code, 200, r.text)
        self.assertTrue(r.json()["核验"]["valid"])
        r2 = self.cli.post("/pipe/fixture/pipe_evt_chain/pipe_both_closed")
        self.assertEqual(r2.status_code, 200, r2.text)
        self.assertTrue(r2.json()["核验"]["valid"])

    def test_路径穿越被拒(self):
        # 百分号编码防止 httpx 客户端归一化，真正打到服务端 resolve 校验
        r = self.cli.post("/pipe/fixture/%2e%2e/%E9%A2%84%E7%BD%AE%E8%BF%9B%E7%A8%8B")
        self.assertEqual(r.status_code, 404)


if __name__ == "__main__":
    unittest.main()
