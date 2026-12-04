# Conditional HTTP configuration origin

配置通过可信本机回环 HTTP 服务发布：`GET /config/<key>` 读取当前正文与强
ETag，`PUT /config/<key>` 做条件写入；在此之上新增**成组发布**
`POST /releases`（一次提交条件、正文与完整直接依赖，按原始请求字节幂等）
和**固定读视图** `POST /views` + `GET/DELETE /views/<view>/<key>`（加载器在
多次 GET 之间看到同一份已提交快照）。

仅依赖 Python 3.9+ 标准库与现有 SQLite 文件（SQLite 3.24+）。保留原有调用
方式：

```python
from conditional_origin import Catalog, handler
from demo import serve          # 上下文管理器，yield 临时端口

catalog = Catalog('config.db')  # 旧版 documents 表会自动迁移，旧库直接重开
httpd = ThreadingHTTPServer(('127.0.0.1', 0), handler(catalog))
```

`Catalog`、`handler(catalog)`、`demo.serve(path)` 的原调用方式不变；原来的
`GET`/`PUT` 语义、报错和 64 KiB 正文边界保持兼容。

## 运行测试与演示

```sh
python3 -B -m unittest -v          # 旧回归 + 发布/视图验收 + 在线迁移验收（共 16 个）
python3 -B demo.py                  # 原有的并发条件写演示
python3 -B example.py               # 最小可运行的发布/读视图/关闭/重试示例
python3 -B moving_example.py        # 最小可运行的在线迁移示例
python3 -B acceptance_demo.py       # 三条验收场景的实际输出与 tracemalloc 峰值
```

`test_acceptance.py` 用真实回环服务覆盖任务的全部验收场景，包括
24 × 64 KiB 依赖链下的 tracemalloc 峰值断言（窗口峰值增量 < 1 MiB）。
`test_moving_origin.py` 覆盖在线迁移：目标被独立连接锁住时源端继续确认写入、
`promote()` 的耗时与 `/proc/self/io` 上限、交接点精确一次、源目录离线后旧视图
与重启行为，以及目标库用 `demo.serve(target)` 独立承接读写。

## 在线迁移到另一块本地盘

`moving_origin.MovingOrigin(source, control_dir)` 在**同一个回环 HTTP 服务**里
保留全部原有路由（`GET/PUT /config`、`POST /releases`、`/views`），并增加两个
串行运维入口。源库会切到 WAL，使迁移用的长读快照从不阻塞业务写；自动检查点由
迁移代码控制，基线用普通文件读写复制（因此计入 `/proc/self/io` 的
`rchar`/`wchar`），目标库最终回到普通 rollback 日志，成为无 sidecar 的独立库。

```python
from moving_origin import MovingOrigin, MoveError

with MovingOrigin('old-disk/config.db', 'move-control') as origin:
    # origin.port 是回环端口；HTTP 客户端可以继续并行读写。
    origin.prepare('new-disk/config.db')        # 在线复制基线 + 增量追平
    # ……期间普通 PUT 与成组发布照常由当前活动库确认……
    try:
        new_path = origin.promote()             # 明确交接点，切换到目标
    except MoveError as error:
        if error.reason == 'not_ready':         # 剩余工作过多
            origin.prepare('new-disk/config.db')  # 同一目标再准备一次
            new_path = origin.promote()
        elif error.reason == 'target_unavailable':
            ...  # 目标缺失/打不开/被别的连接锁住；源仍是唯一活动库，可重试
```

要点：

- **何时再次 `prepare()`**：`prepare()` 可以对同一 `target` 反复调用，补齐上次
  以来新确认的写入；若 `promote()` 返回 `MoveError(reason='not_ready')`，说明
  剩余差异超过快速切换预算，再 `prepare()` 一次后重试即可。目标损坏（属于本次
  迁移的文件）会在下次 `prepare()` 时从头重建；非本次迁移的既有文件一律拒绝并
  原样保留。
- **目标故障不影响源端写入**：准备期间目标被独立 SQLite 连接锁住或不可写时，
  能在源库完成的 PUT/组发布既不会失败也不会等待目标解锁；`promote()` 快速返回
  `target_unavailable`，源继续是唯一活动库，已确认写入可读、新写入仍可确认。
- **交接点与精确一次**：`promote()` 在一把写锁内刷新快照、只追平剩余的小差异、
  校验版本/正文长度/发布 ID 一致后翻转活动路径。此前在源确认的写入完整进入目标，
  此后新写入由目标确认；正在等待锁的请求在某一个活动库按生效状态完整执行一次。
  成功组发布的原始请求字节在目标上仍取回原回执，版本不再前进。
- **视图**：已打开的视图固定在打开时的库文件上，服务关闭前即使源目录已离线也
  能继续读到原正文；服务关闭重开后旧视图 ID 按原契约失效（404）。
- **何时可以回收源目录**：仅当 `promote()` 已成功返回目标路径，并且服务已关闭
  或已用同一 `control_dir` 重新打开（状态文件记录活动库为目标，即使最初的
  `source` 路径已不存在也会直接用目标启动）。未切换就关闭再重开时，源仍是活动
  库，可以重新准备。`control_dir` 是独立运维目录，回收源盘后仍需可访问。
- 成功后的目标是一份可用原 `demo.serve(target)` 独立承接读写的普通 SQLite 库。

### 最小迁移示例（完整可运行版本见 `moving_example.py`）

```python
import tempfile
from pathlib import Path
from moving_origin import MovingOrigin, MoveError

with tempfile.TemporaryDirectory() as temp:
    root = Path(temp)
    source, control = root / 'old' / 'config.db', root / 'control'
    target = root / 'new' / 'config.db'
    source.parent.mkdir(); target.parent.mkdir()

    with MovingOrigin(source, control) as origin:
        origin.prepare(target)          # 业务写入在此期间持续被确认
        try:
            new_path = origin.promote()  # 短停顿的明确交接点
        except MoveError as error:
            assert error.reason == 'not_ready'
            origin.prepare(target)       # 再追平一次
            new_path = origin.promote()
    # promote 成功并停服/重开后，才能回收源目录；control_dir 保留到迁移结束。
```

## 最小可运行示例

下面这段程序直接启动真实 HTTP 服务，完成“创建上游 → 成组发布依赖 → 开视图 →
按序读取 → 关闭视图”。完整可运行版本见 [`example.py`](example.py)。

```python
import base64, json, tempfile
from pathlib import Path
import http.client
from demo import serve

def call(port, method, path, obj=None, raw=None, headers=None):
    conn = http.client.HTTPConnection('127.0.0.1', port, timeout=5)
    try:
        body = raw if raw is not None else (
            json.dumps(obj, separators=(',', ':')).encode() if obj else None)
        conn.request(method, path, body, headers or {})
        r = conn.getresponse()
        return r.status, {k.lower(): v for k, v in r.getheaders()}, r.read()
    finally:
        conn.close()

with tempfile.TemporaryDirectory() as temp, serve(Path(temp) / 'config.db') as port:
    # 1) 普通 PUT 建上游 core，得到强 ETag "1"
    st, h, _ = call(port, 'PUT', '/config/core', raw=b'core-v1',
                    headers={'If-None-Match': '*'})
    core_etag = h['etag']

    # 2) 一次发布 relay：条件针对发布前标签，requires 锁定 core 的确切版本
    release = {'id': 'roll-1', 'changes': [{
        'key': 'relay', 'if_match': None,          # relay 尚不存在
        'body': base64.b64encode(b'relay-v1').decode(),
        'requires': [{'key': 'core', 'etag': core_etag}]}]}
    raw = json.dumps(release, separators=(',', ':')).encode()
    st, _, receipt = call(port, 'POST', '/releases', raw=raw)
    assert st == 201 and json.loads(receipt)['changes'][0]['etag'] == '"1"'

    # 3) 打开以 relay 为根的固定视图；entries 按依赖在前、键名最小优先排序
    st, _, data = call(port, 'POST', '/views', obj={'roots': ['relay']})
    view = json.loads(data)
    vid = view['view']
    print([(e['key'], e['etag']) for e in view['entries']])
    # -> [('core', '"1"'), ('relay', '"1"')]

    # 4) 加载器每次 GET 取一个正文，ETag 即视图项标签
    for e in view['entries']:
        st, h, body = call(port, 'GET', f"/views/{vid}/{e['key']}")
        print(e['key'], st, h['etag'], body)

    # 5) 用完关闭；重复关闭或未知 ID 同样返回 204
    call(port, 'DELETE', f'/views/{vid}')
```

等价的线上 HTTP 报文（服务由你自己的 `Catalog` + `handler` 启动）：

```sh
curl -sS -X PUT http://127.0.0.1:8765/config/core \
  -H 'If-None-Match: *' --data-binary 'core-v1' -D - -o /dev/null
curl -sS -X POST http://127.0.0.1:8765/releases \
  -H 'Content-Type: application/json' \
  --data '{"id":"roll-1","changes":[{"key":"relay","if_match":null,
  "body":"cmVsYXktdjE=","requires":[{"key":"core","etag":"\"1\""}]}]}'
curl -sS -X POST http://127.0.0.1:8765/views -H 'Content-Type: application/json' \
  --data '{"roots":["relay"]}'
curl -sS http://127.0.0.1:8765/views/<view-id>/core -D - -o core.bin
curl -sS -X DELETE http://127.0.0.1:8765/views/<view-id>
```

## 接口与约束速查

| 入口 | 说明 |
| --- | --- |
| `GET /config/<key>` | 当前活动正文与强 ETag；撤下/不存在为 404 |
| `PUT /config/<key>` | 原条件写：`If-None-Match: *` 创建，单个强 `If-Match` 替换；无条 件 428，条件不符 412（带当前 ETag），弱标签/ framing 错 400，正文 > 64 KiB 413。替换保留该键原有依赖；若会使其他活动配置的版本引用失效，返回 `409 {"error":"dependency_conflict"}` 且什么都不改 |
| `POST /releases` | 请求体上限 3 MiB；`id` 为 1–64 位 ASCII 字母/数字/`-`/`_`；`changes` 1–32 项、键不重复；每键 1–64 字符键名规则；每项 `body` 为标准 Base64（解码 ≤ 64 KiB，可含 NUL）；`requires` ≤ 8 项、目标键不重复 |
| `POST /views` | 请求体上限 8 KiB；`roots` 1–8 个不同键；闭包 ≤ 32 份正文、总计 ≤ 2 MiB；每进程最多 4 个活动视图 |
| `GET /views/<view>/<key>` | 仅视图内键返回快照正文与当时 ETag；未知视图或视图外键一律 404 |
| `DELETE /views/<view>` | 关闭视图；同格式的已关闭/未知 ID 也返回 204 |

发布提交顺序（同一个 SQLite 写事务）：

1. 按**提交前状态**核对全部写条件；任一不符返回
   `412 {"error":"precondition_failed","key":<键名最小的不匹配键>,"etag":<当前 ETag 或 null>}`。
2. 在**拟提交的完整活动配置**（含本次未改动的键）上核对依赖：目标必须活动且
   ETag 为发布后的确切版本；`{"key":"x","from_release":true}` 必须对应同次发布中
   对 `x` 的创建/替换，否则 `409 {"error":"dependency_conflict"}`。
3. 依赖图成环返回 `409 {"error":"dependency_cycle"}`（先报引用缺失/版本不符，
   再报环）。
4. 成功 ID 额度为每库 256 个；新 ID 超额返回 `409 {"error":"release_limit"}`。
   每库不同键上限 4096（含已撤下键）。
5. 所有成员写入、回执与成功 ID 一起提交；每个创建/替换/撤下都让该键版本 +1，
   ETag 形如 `"1"`、`"2"`……键名撤下后可重建，但 ETag 永不复用该键历史版本。

成功回执按按键名排序：

```json
{"id":"roll-7","changes":[{"key":"relay","etag":"\"3\""},{"key":"core","etag":null}]}
```

撤下项的 `etag` 为 `null`。错误响应统一为带 `error` 字段的 JSON：
`invalid_request`(400)、`body_too_large`(413)、`precondition_failed`(412)、
`dependency_conflict` / `dependency_cycle` / `release_id_conflict` /
`release_limit` / `view_limit`(409)、`root_not_found`(404)、
`view_too_large`(413)。

## 条件过期或没收到回执怎么办

- **收到 `412 precondition_failed`**：回执里给出了按键名排序第一个不匹配的
  `key` 和它的当前 `etag`（键不存在/已撤下时为 `null`）。不要直接重试原请求：
  重新 `GET /config/<key>`（或重新打开一个视图）拿到最新标签，按新状态重算
  `if_match` 与 `requires` 中的确切 ETag；同次发布内的上下游互相引用时优先用
  `{"key":"...","from_release":true}`，服务会在提交时解析为同次结果。失败的
  请求不占用发布 ID，因此**可以沿用同一个 `id`** 提交修正后的字节。若要同时
  刷新上游与下游引用，把它们放进同一次 `changes`；也可以先发布“解除依赖”，
  再撤下上游。
- **客户端在收到响应前断开/超时（回执可能已提交）**：用**完全相同的原始请求
  字节**（同一 `id`、同一 JSON 文本与编码，不要重新序列化或改空白）重试。
  服务按原始字节识别成功重试：同一 ID + 相同字节返回原来的 `201` 和原回执字节，
  不重新校验条件、ETag 不再前进；该保证持久化在 SQLite 中，**服务关闭重开后
  仍然有效**。
- **重试得到 `409 release_id_conflict`**：该成功 ID 已随**不同字节**提交过，
  说明你这次重发的字节与当初不一致（常见于重新生成 JSON、改了缩进或 Base64）。
  此时应改用一个新的发布 ID；切勿用新字节覆盖旧回执。
- **`409 dependency_conflict` / `dependency_cycle`**：整组发布均未生效，所有
  成员保持原样；修正引用标签、补齐同次变更或打破环后重新提交即可。
- **`409 view_limit`**：本进程已有 4 个活动视图；`DELETE` 一个旧视图后再开。
  视图是**进程内**固定快照：发布、撤下、重建或其他视图的开关都不改变已开视图
  的范围与字节；服务关闭即释放全部视图资源，重开后旧视图 ID 返回 404（但已成功
  的发布回执仍可按上述方式重放）。视图正文保存在 SQLite 快照表中，Python 堆中
  不按视图装载整套正文，因此大链视图的 `tracemalloc` 峰值增量远低于 1 MiB。

## 原有演示输出

```text
created=201 concurrent_put=200,412 final_etag="2" bytes=winning_edit
```
