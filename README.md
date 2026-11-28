# Durable SQLite Change Feed

KV 写入和对应的变更事件在同一 SQLite 事务中提交，顺序号表示提交顺序；无实际值变化的重复 put 不生成事件。多个具名消费者各自读取未确认的有序事件并确认已处理的连续前缀。事件保留到所有已注册消费者都确认后，由 prune 显式回收。状态及消费游标跨进程重开保留；删除事件包含删除前旧值。

消费者确认是调用方给出的连续前缀承诺，本库不验证下游副作用是否完成。没有消费者时 prune 不回收；确认慢的消费者会保留日志。数据和事件存于同一个 SQLite 数据库，不提供外部消息投递、租约抢占或并发消费者协调；不会强行删除未确认事件。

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
