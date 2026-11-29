import React, { useEffect, useState } from "react";
import { 取, 递 } from "../api.js";
import Table from "../Table.jsx";

const 两臂 = ["close_gen_stamp", "pipe_evt_chain"];

export default function 管道页() {
  const [rows, setRows] = useState([]);
  const [核验, set核验] = useState(null);
  const [查询, set查询] = useState(null);
  const [err, setErr] = useState("");
  const [表单, set表单] = useState({ 管道号: "p0", 目标进程号: "32", 写端进程号: "31", 臂: 两臂[0] });
  const [管号, set管号] = useState("p0");

  const reload = () =>
    Promise.all([取("/管道"), 取("/管道核验")])
      .then(([ps, v]) => {
        setRows(ps);
        set核验(v);
      })
      .catch((e) => setErr(String(e.message || e)));

  useEffect(() => {
    reload();
  }, []);

  const 跑 = (p, body) => 递(p, body).then(reload);
  const 查 = () =>
    取(`/pipe/close/${encodeURIComponent(管号)}`)
      .then(set查询)
      .catch((e) => setErr(String(e.message || e)));

  return (
    <div>
      <h1 className="题">管道关闭投递</h1>
      <p className="述">
        写端 close / shutdown 与 SIGPIPE（signo=13）同票：已关宣称必须有投递证据，否则错码
        <b> PIPE_GHOST</b>。物化二选一互斥——世代戳（close_gen）或事件链（seq+tail_hash），核证只吃本管一条路径。
      </p>
      {err && <pre className="码">{err}</pre>}

      {核验 && (
        <div className="格">
          <div className="格项">
            <b>{String(核验.valid)}</b>
            <span>全量 valid{核验.错码 ? `（${核验.错码}）` : ""}</span>
          </div>
          <div className="格项">
            <b>{核验.管道数}</b>
            <span>管道数</span>
          </div>
          <div className="格项">
            <b>{核验.假关闭.length}</b>
            <span>假关闭数</span>
          </div>
          <div className="格项">
            <b>
              {核验.世代戳臂数}/{核验.事件链臂数}
            </b>
            <span>戳臂/链臂</span>
          </div>
        </div>
      )}

      <h2 className="节题">建管（选物化臂）</h2>
      <div className="行">
        <input
          value={表单.管道号}
          onChange={(e) => set表单({ ...表单, 管道号: e.target.value })}
          placeholder="管道号"
        />
        <input
          value={表单.目标进程号}
          onChange={(e) => set表单({ ...表单, 目标进程号: e.target.value })}
          placeholder="目标进程号"
        />
        <input
          value={表单.写端进程号}
          onChange={(e) => set表单({ ...表单, 写端进程号: e.target.value })}
          placeholder="写端进程号"
        />
        <select
          value={表单.臂}
          onChange={(e) => set表单({ ...表单, 臂: e.target.value })}
          style={{ font: "inherit", background: "var(--panel)", color: "var(--ink)" }}
        >
          {两臂.map((a) => (
            <option key={a} value={a}>
              {a}
            </option>
          ))}
        </select>
        <button className="主钮" onClick={() => 跑("/管道", 表单)}>
          建管
        </button>
      </div>

      <h2 className="节题">关闭 / 重开（同票路径）</h2>
      <div className="行">
        <input value={管号} onChange={(e) => set管号(e.target.value)} placeholder="管道号" />
        <button className="主钮" onClick={() => 跑("/管道/关闭", { 管道号: 管号, 源: "close" })}>
          close（读端仍开→SIGPIPE）
        </button>
        <button className="次" onClick={() => 跑("/管道/关闭", { 管道号: 管号, 源: "shutdown" })}>
          shutdown
        </button>
        <button className="次" onClick={() => 跑("/管道/关闭", { 管道号: 管号, 源: "close", 读端亦关: true })}>
          双端皆关
        </button>
        <button className="次" onClick={() => 跑("/管道/重开", { 管道号: 管号 })}>
          reopen（旧令作废）
        </button>
        <button className="次" onClick={查}>
          查 /pipe/close
        </button>
        <button className="次" onClick={reload}>
          刷新
        </button>
      </div>

      <h2 className="节题">管道页（宣称 / 令号 / 世代或链尾分列）</h2>
      <Table
        columns={[
          { key: "管道号", title: "管道号" },
          { key: "目标进程号", title: "目标pid" },
          { key: "臂", title: "物化臂" },
          {
            key: "宣称",
            title: "宣称",
            className: (r) => (r.宣称 === "已关" ? (r.valid ? "通" : "拒") : "跑"),
          },
          { key: "读端态", title: "读端态" },
          { key: "令号", title: "令号(pipe-)", render: (r) => r.令号 || "—" },
          { key: "signo", title: "signo", render: (r) => r.signo || "—" },
          {
            key: "close_gen",
            title: "世代戳 close_gen",
            render: (r) => (r.臂 === "close_gen_stamp" ? r.close_gen || "∅(无戳)" : "—（链臂不写戳）"),
          },
          {
            key: "链尾",
            title: "链尾 seq/hash",
            render: (r) =>
              r.臂 === "pipe_evt_chain"
                ? `${r.链seq}#${(r.链尾hash || "").slice(0, 10)}`
                : "—（戳臂不写链）",
          },
          { key: "世代", title: "世代" },
          {
            key: "valid",
            title: "valid",
            className: (r) => (r.valid ? "通" : "拒"),
            render: (r) => (r.valid ? "true" : `false ${r.错码}`),
          },
          { key: "失败", title: "失败因", render: (r) => (r.失败 && r.失败.length ? r.失败.join("；") : "—") },
        ]}
        rows={rows}
      />

      {查询 && (
        <>
          <h2 className="节题">查询口 /pipe/close/{管号}</h2>
          <div className="码">
            {JSON.stringify(
              {
                管道号: 查询.管道号,
                宣称: 查询.宣称,
                令号: 查询.令号,
                证据形态: 查询.证据形态,
                close_gen: 查询.close_gen,
                世代: 查询.世代,
                链尾hash: 查询.链尾hash,
                valid: 查询.valid,
                错码: 查询.错码,
                失败: 查询.失败,
              },
              null,
              2
            )}
          </div>
        </>
      )}

      <h2 className="节题">预置夹具（两套臂 × 两套读端态分目录）</h2>
      <div className="行">
        {两臂.map((臂) =>
          ["pipe_ro_open", "pipe_both_closed"].map((景) => (
            <button
              key={臂 + 景}
              className="次"
              onClick={() => 跑(`/pipe/fixture/${臂}/${景}`, {})}
              title={景 === "pipe_ro_open" ? "读端仍开，必须见 SIGPIPE" : "双端皆关，无令亦真关"}
            >
              {臂}/{景}
            </button>
          ))
        )}
      </div>
    </div>
  );
}
