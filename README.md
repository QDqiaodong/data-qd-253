# Durable SQLite Change Feed

KV 写入和对应的变更事件在同一 SQLite 事务中提交，顺序号表示提交顺序；无实际值变化的重复 put 不生成事件。多个具名消费者各自读取未确认的有序事件并确认已处理的连续前缀。除全量消费者外，还可注册只接指定命名空间的范围订阅（见下文）。事件保留到不再有任何投递义务后，由 prune 显式回收。状态及消费游标跨进程重开保留；删除事件包含删除前旧值。

消费者确认是调用方给出的连续前缀承诺，本库不验证下游副作用是否完成。没有消费者时 prune 不回收；确认慢的消费者会保留日志。数据和事件存于同一个 SQLite 数据库，不提供外部消息投递、租约抢占或并发消费者协调；不会强行删除未确认事件。

## 范围订阅（scoped subscription）

只关心少数命名空间的消费者用 `register_scoped(consumer, scopes)` 注册：`scopes` 是 1–8 个互异命名空间（非空、不含 `/`、可编码为 UTF-8 的字符串），顺序无意义。键在第一个 `/` 两边均非空时归入左边命名空间（`blue/a/b` 属 `blue`）；其余键只投递给全量消费者。新名称从注册时的历史水位起步，只接注册后提交的变更，即使日志最近几条或整张表已经回收。同名同范围重复注册只返回已有确认位置；参数无效、试图更换范围、与已注册全量名称或装载中的新名称相撞都抛 `ValueError` 且不改任何进度。`register`/`start_bootstrap` 对已存在的范围订阅名称同样抛 `ValueError`，全量装载仍负责全库快照。

范围订阅用同一个 `read(consumer, limit=...)` 接流：只返回确认位置之后且属于其范围的事件，按全局 `seq` 递增，`limit` 只计匹配事件，事件格式与全量读取相同。`acknowledge(consumer, seq)` 是对本订阅中截至该序号全部匹配事件已处理的承诺：重复确认当前值总是成功（即使该位置没有匹配事件）；向前确认必须落在本订阅的一条匹配变更上，可以跳过无关序号；序号须为整数且不能为布尔值，倒退、未来序号或其他范围的事件都抛 `ValueError`，失败后进度不变。

`prune()` 在一次调用中删除每条已无投递义务的日志并返回实际删除的 `changes` 行数：任一全量消费者未确认到、或任一活动装载的 `cut` 小于该序号、或任一匹配范围订阅未确认到的事件都会保留，其余删除——即使前后仍有必须保留的行。回收形成的合法缺号不会让范围订阅误报日志丢失，也不会让全量流或装载接流缺事件。

```python
from pathlib import Path
from tempfile import TemporaryDirectory
from changefeed import ChangeFeed

with TemporaryDirectory() as tmp:
    feed = ChangeFeed(Path(tmp) / "state.db")
    feed.register("audit")                            # 全量审计
    assert feed.register_scoped("routes", ["red", "blue"]) == 0

    feed.put("red/a", b"A")      # seq 1 → routes
    feed.put("green/b", b"G")    # seq 2 → 只给全量消费者
    feed.put("blue/c", b"C")     # seq 3 → routes

    events = feed.read("routes", limit=10)
    assert [e["seq"] for e in events] == [1, 3]
    feed.acknowledge("routes", 1)                     # 确认落在匹配事件上

    try:
        feed.acknowledge("routes", 2)                 # 2 是 green/b，不在范围内
    except ValueError:
        pass                                          # 进度保持 1，不丢事件
    assert [e["seq"] for e in feed.read("routes")] == [3]

    feed.acknowledge("routes", 3); feed.acknowledge("audit", 3)
    assert feed.prune() == 3                          # 三条都已无投递义务
```

## 新副本引导（bootstrap）

`start_bootstrap(consumer)` 固定一个切点 `cut`（开始时已提交的最后一个序号，日志清空后仍取自历史水位），并把切点时刻的 KV 快照存入数据库中的 `bootstrap_items`，返回不透明票据 `(ticket, cut)`。装载方用 `bootstrap_page(ticket, after=..., limit=...)` 按键的 Unicode 码点顺序分批取 `(key, value)`，只持有当前页和 `after` 即可续读；进程可退出，重开同一数据库后继续。切点之后写入/删除/更新不会进入既有票据的快照，接受新切点之前已有的键；别处写入照常可用。

装载期间：已有消费者的 `read` 只交到 `cut`，`acknowledge` 不能越过 `cut`；新名称尚不可 `read`，`register` 同名会抛 `ValueError`。每个活动装载都独立保护 `cut` 之后的变更，`prune` 只会回收普通确认与全部活动切点共同允许的旧前缀。装载方应用完全部页后调用 `finish_bootstrap(ticket)`（返回 `cut`）：新名称从 `cut` 继续接流，已有名称也改从 `cut` 继续，均无空窗。无法继续时调用 `abort_bootstrap(ticket)`：只解除本次保护，已有消费者保留其旧索引实际确认的位置，新名称不注册。结束后的票据再使用会抛 `KeyError`。

```python
from pathlib import Path
from tempfile import TemporaryDirectory
from changefeed import ChangeFeed

with TemporaryDirectory() as tmp:
    path = Path(tmp) / "state.db"; feed = ChangeFeed(path)
    for key, value in [("a", b"A"), ("b", b"B"), ("c", b"C")]:
        feed.put(key, value)
    feed.register("index"); feed.acknowledge("index", 3); feed.prune()

    ticket, cut = feed.start_bootstrap("index")     # 切点 = 3
    page = feed.bootstrap_page(ticket, limit=2)     # (("a", b"A"), ("b", b"B"))
    after = page[-1][0]

    # 允许退出进程；同一数据库上的新连接按相同票据与 after 续读。
    resumed = ChangeFeed(path)
    assert resumed.bootstrap_page(ticket, after=after) == (("c", b"C"),)
    resumed.delete("b"); resumed.put("aa", b"AA")   # 切点后的写入不进快照

    resumed.finish_bootstrap(ticket)                # 新副本装载完成，从 3 接流
    assert [e["seq"] for e in resumed.read("index")] == [4, 5]

    # 装载失败则取消：旧索引仍停在原确认位置，不前进到切点。
    ticket2, _ = resumed.start_bootstrap("index")
    resumed.abort_bootstrap(ticket2)
    assert [e["seq"] for e in resumed.read("index")] == [4, 5]
```

Python 3.9+，仅标准库。样例使用临时数据库。运行：python3 -m unittest discover -s tests -v；python3 demo.py。
