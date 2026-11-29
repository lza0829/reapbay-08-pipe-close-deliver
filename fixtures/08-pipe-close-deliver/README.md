# 08-pipe-close-deliver 预置夹具

两个维度分目录：

- 物化臂（互斥，核证只吃本管一条路径）
  - `close_gen_stamp/` —— 管道关闭世代戳臂：`close_gen` 戳 + 廊令，缺令整票撤回
  - `pipe_evt_chain/` —— 管道事件链追加臂：`seq + tail_hash` 链，令挂链尾，缺节点不得宣称已关
- 读端态（决定是否必须有 SIGPIPE 令）
  - `pipe_ro_open.json` —— 读端仍开：必须看到 `signo=13` 的 `pipe-` 廊令
  - `pipe_both_closed.json` —— 双端皆关：无令亦为真关闭，且仅此态可 reopen（旧令作废）

装载口：`POST /api/管道/夹具/{臂}/{场景}`，例：
`POST /api/管道/夹具/close_gen_stamp/pipe_ro_open`

假关闭错码：`PIPE_GHOST`。
