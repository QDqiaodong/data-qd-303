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
python3 -B -m unittest -v          # 一条命令运行旧回归 + 新增验收测试（共 10 个）
python3 -B demo.py                  # 原有的并发条件写演示
python3 -B example.py               # 最小可运行的发布/读视图/关闭/重试示例
python3 -B acceptance_demo.py       # 三条验收场景的实际输出与 tracemalloc 峰值
```

`test_acceptance.py` 用真实回环服务覆盖任务的全部验收场景，包括
24 × 64 KiB 依赖链下的 tracemalloc 峰值断言（窗口峰值增量 < 1 MiB）。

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
