# Durable SQLite Change Feed

KV 写入和对应的变更事件在同一 SQLite 事务中提交，顺序号表示提交顺序；无实际值变化的重复 put 不生成事件。多个具名消费者各自读取未确认的有序事件并确认已处理的连续前缀。除全量消费者外，还可注册只接指定命名空间的范围订阅（见下文）。事件保留到不再有任何投递义务后，由 prune 显式回收。状态及消费游标跨进程重开保留；删除事件包含删除前旧值。

消费者确认是调用方给出的连续前缀承诺，本库不验证下游副作用是否完成。没有消费者时 prune 不回收；确认慢的消费者会保留日志。数据和事件存于同一个 SQLite 数据库，不提供外部消息投递、租约抢占或并发消费者协调；不会强行删除未确认事件。

## 范围订阅（scoped subscription）

只关心少数命名空间的消费者用 `register_scoped(consumer, scopes)` 注册：`scopes` 是 1–8 个互异命名空间（非空、不含 `/`、可编码为 UTF-8 的字符串），顺序无意义。键在第一个 `/` 两边均非空时归入左边命名空间（`blue/a/b` 属 `blue`）；其余键只投递给全量消费者。新名称从注册时的历史水位起步，只接注册后提交的变更，即使日志最近几条或整张表已经回收。同名同范围重复注册只返回已有确认位置；参数无效、试图更换范围、与已注册全量名称或装载中的新名称相撞都抛 `ValueError` 且不改任何进度。`register`/`start_bootstrap` 对已存在的范围订阅名称同样抛 `ValueError`，全量装载仍负责全库快照。

范围订阅用同一个 `read(consumer, limit=...)` 接流：只返回确认位置之后且属于其范围的事件，按全局 `seq` 递增，`limit` 只计匹配事件，事件格式与全量读取相同。`acknowledge(consumer, seq)` 是对本订阅中截至该序号全部匹配事件已处理的承诺：重复确认当前值总是成功（即使该位置没有匹配事件）；向前确认必须落在本订阅的一条匹配变更上，可以跳过无关序号；序号须为整数且不能为布尔值，倒退、未来序号或其他范围的事件都抛 `ValueError`，失败后进度不变。

`prune()` 在一次调用中删除每条已无投递义务的日志并返回实际删除的 `changes` 行数：任一全量消费者未确认到、或任一活动装载的 `cut` 小于该序号、或任一匹配范围订阅未确认到的事件都会保留，其余删除——即使前后仍有必须保留的行。回收形成的合法缺号不会让范围订阅误报日志丢失，也不会让全量流或装载接流缺事件。

## 并行订阅（parallel subscription，按键接力）

同一路由索引可以开多个 worker 共同消化一个 `ChangeFeed`：`register_parallel(consumer, scopes)` 的名称、范围与命名空间归属规则与 `register_scoped` 完全一致，返回注册时的全局已提交水位，只承接此后提交的匹配事件。同名同范围重试返回原水位并保留全部领取/完成进度；换范围、与旧式全量/范围订阅或活动装载同名都抛 `ValueError`，旧式入口同样不能接管并行名称。最多 32 个并行订阅，每个最多 8 个命名空间。

`claim_parallel(consumer, *, limit=100, lease_seconds=30)` 返回 `(token, event)` 元组组成的元组，`event` 与 `read` 的字典格式相同，`token` 是库分配的非空不透明字符串。每个键只有最早的未完成事件可被领取，未过期的领取会让该键暂时跳过，因此一个热键卡住时空闲 worker 仍可领取其他键；同一个键的删除与重建严格按提交顺序接力。结果按 `seq` 由小到大、至多 `limit`（1–100）项；`lease_seconds` 为 1–3600，两者都必须是非布尔整数。不同订阅各自维护领取，互不阻塞。`complete_parallel(consumer, token)` 只接受本订阅仍有效的本次领取，返回完成的事件序号，随后该键的下一条才可领取。到期时刻本身即视为过期：原事件可被重新领取，且新 token 与此前任何 token 都不同；过期、已用、未知或属于其他订阅的 token 一律抛 `ValueError` 且不改任何状态。两个新入口遇到未知或非并行名称抛 `KeyError`；旧 `read`/`acknowledge` 对并行名称沿用未知名称行为。

这是**至少一次**投递：worker 崩溃、租约超时后同一事件会带着新 token 再次发出。调用方的外部索引写入必须按 `(键, seq)` 幂等处理重复与迟到投递——完成只表示该序号已处理，库不验证下游副作用。可用 `ChangeFeed(path, clock=...)` 注入无参秒钟函数便于测试，省略时使用系统时钟；访问同一库的所有连接必须共用同一非倒退时基（默认墙钟可跨进程比较，故重开库后旧租约仍会按时过期）。

`prune()` 把并行订阅纳入同一套逐行保留判断：任一适用的并行订阅尚未完成某条变更（无论未领取、处理中还是已超时）就保留该行；只有全部适用订阅都完成，且旧式全量、范围订阅与活动装载也解除保留义务后才回收。较早的键卡住不会挡住同次回收中其他已无义务的较晚行；库中只有并行订阅时，从未匹配任何订阅的变更也可单独回收。完全没有消费者和装载时仍不回收。

```python
from pathlib import Path
from tempfile import TemporaryDirectory
from changefeed import ChangeFeed

# 调用方自己的外部索引：按 (键, seq) 记录已应用版本，天然幂等。
applied = {}

def index_write(key, seq, event):
    if applied.get(key, -1) >= seq:
        return  # 重复或迟到投递：同一个 (键, seq) 只生效一次
    applied[key] = seq

with TemporaryDirectory() as tmp:
    feed = ChangeFeed(Path(tmp) / "state.db")
    assert feed.register_parallel("routes", ["red", "blue"]) == 0
    feed.put("red/hot", b"A"); feed.delete("red/hot"); feed.put("red/free", b"B")

    # 每个 worker 领取一批租约；每个键只给出最早的未完成事件。
    for token, event in feed.claim_parallel("routes", limit=100, lease_seconds=30):
        index_write(event["key"], event["seq"], event)   # 外部写入按 (键, seq) 幂等
        feed.complete_parallel("routes", token)          # 该键的下一条现在才可领取

    # 租约到期后重新领取会拿到同一事件，但 token 已变：
    #   1) 旧 token 完成时抛 ValueError，绝不改变新领取；
    #   2) 外部索引按 (键, seq) 去重，重复/迟到投递写成同一个版本即可。
    for token, event in feed.claim_parallel("routes"):
        try:
            feed.complete_parallel("routes", token)
        except ValueError:
            pass  # token 已过期或被别的 worker 用掉：本次结果作废，等下一轮领取
    feed.prune()  # 只回收所有适用订阅都已完成、且无其他保留义务的行
```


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

## 条件批提交（观察票据）

管理端迁移一批键时先观察、后提交：`observe_ranges(ranges)` 接收 1–8 个 `(lower, upper)` 对，按 Unicode 码点顺序解释为左闭右开区间；端点是非空、不超过 256 字节的 UTF-8 字符串且 `lower < upper`，区间可相邻但不得重叠，输入顺序无意义。返回 `(ticket, cut, rows)`：`rows` 是区间内至多 256 个、按键排序的 `(key, bytes_value)`，`cut` 是观察时最后已提交的全局序号（空历史为 0，回收不会使其倒退），三者取自同一数据库状态。票据是库分配的非空不透明字符串，可在另一连接或进程重开后使用。

票据在“当前水位与 `cut` 之差不超过 512”时有效；每库至多 16 个未结束票据（含已冲突票据），超额或失败的观察抛 `ValueError` 且不占容量。`discard_observation(ticket)` 结束票据并返回 `None`；提交、放弃遇到未知、已结束或已过期票据都抛 `KeyError`。只要 `cut` 之后有一次**实际提交**的变更落入任一观察区间（即使键后来恢复原值或删回缺失状态、即使日志已回收），票据就永久冲突；区间外写入、无变化 `put`、对缺失键的 `delete` 和回滚的写入都不产生冲突。判断冲突的附加数据随窗口和票据回收，不随历史累计。

`commit_batch(ticket, operations)` 在**同一个 SQLite 事务**内完成校验与写入：`operations` 是 1–64 个 `("put", key, bytes)` 或 `("delete", key)`，键非空、不超过 256 字节且在批内唯一、值不超过 4096 字节，并且每个键都必须落在票据区间内。校验顺序固定为：先格式（`ValueError`），再确认票据可用（`KeyError`），再核对覆盖范围（`ValueError`），最后检查观察冲突（`ObservationConflict`，它是公开的 `ValueError` 子类）；覆盖与冲突检查对本来会整批无变化的请求同样生效。有效批次按输入顺序执行，复用单键操作的值、空操作与事件语义，返回实际产生的序号元组；整批无变化返回 `()`、不推进水位，但仍结束票据。参数错误、冲突或 SQL 写入失败都不结束票据，且 KV、事件、水位与其他票据的冲突状态不留任何部分结果。重试前无需重新观察，冲突后则应重新 `observe_ranges` 再提交。

## 整批消费者（register_commits）

索引副本需要拿到**整次提交**才能在自己的事务里一起删旧路由、写新路由。`register_commits(consumer)` 注册整批消费者，首次注册从当时全局水位起步并返回该值，同名重复注册返回当前确认位置；与全量、范围、并行名称或活动装载互撞抛 `ValueError`，最多 32 个整批消费者（不限制旧消费者）。旧 `read`/`acknowledge` 对整批名称沿用未知名称行为，整批入口对未知或其他类型名称抛 `KeyError`。

`read_commits(consumer, *, event_limit=100)` 返回 `(last_seq, events)` 对的元组，每一对是一次提交：单键旧调用各自成组，一次 `commit_batch` 的全部事件成一组（无变化批次不出现），事件字典格式与旧 `read` 一致。`event_limit` 是 1–256 的非布尔整数；按序返回能装入预算的最长**整组**前缀，首组自身超预算时单独返回整个首组，无组可读时返回 `()`。`acknowledge_commit(consumer, last_seq)` 确认截至该提交末尾的所有完整组，允许跳过若干组直接确认，重复确认当前位置总是成功（即便该行已回收）；中间事件、倒退、超前或非整数序号（含布尔值）抛 `ValueError` 且进度不动。

整批消费者为完整未确认后缀保留事件：某组在被整批确认前不可局部回收；确认后，范围/并行订阅仍可单独保留组内它们需要的行，其余允许先删。后来注册的整批消费者从当前水位起步，不会把旧组残留行当成新提交。`prune()` 把整批消费者的最小确认位置并入回收义务，返回实际删除的事件数。

```python
from pathlib import Path
from tempfile import TemporaryDirectory
from changefeed import ChangeFeed, ObservationConflict

with TemporaryDirectory() as tmp:
    path = Path(tmp) / "routes.db"
    admin = ChangeFeed(path)
    admin.register("audit")                       # 旧的逐条全量审计
    admin.put("route/old", b"A")                  # 单键旧调用，自成一次提交
    index = ChangeFeed(path)
    assert index.register_commits("routes") == 1  # 整批索引从当前水位起步

    # 管理端先观察要迁移的键区间，再决定删什么、写什么。
    ticket, cut, rows = admin.observe_ranges([("route/", "route0")])
    assert rows == (("route/old", b"A"),)

    # 另一连接在观察之后改动了同一区间（哪怕最后把值恢复回来）。
    other = ChangeFeed(path)
    other.delete("route/old"); other.put("route/old", b"A")
    try:
        admin.commit_batch(ticket, [("put", "route/new", b"A"), ("delete", "route/old")])
    except ObservationConflict:
        ticket, cut, rows = admin.observe_ranges([("route/", "route0")])  # 重新观察

    # 重新观察后，整次迁移作为一个事务、一组事件提交（删除与写入连续编号）。
    assert admin.commit_batch(
        ticket, [("put", "route/new", b"A"), ("delete", "route/old")]) == (4, 5)

    # 索引端按预算逐页读取整组：单键提交各自是单事件组，多事件的迁移组永远
    # 作为整体返回（event_limit=1 也不会把它拆成半组），每组在一个副本事务
    # 内应用后再按组确认。
    applied = []
    while True:
        page = index.read_commits("routes", event_limit=1)
        if not page:
            break
        for last_seq, events in page:
            applied.extend((e["key"], e["operation"]) for e in events)
            index.acknowledge_commit("routes", last_seq)
    assert applied == [
        ("route/old", "delete"),                  # seq 2：冲突期间的单键删除
        ("route/old", "put"),                     # seq 3：冲突期间的单键重建
        ("route/new", "put"), ("route/old", "delete")]  # seq 4,5：整组迁移
    assert index.read_commits("routes") == ()

    # 后来注册的整批消费者从当前水位起步，不会把旧组残留行当成新提交。
    assert ChangeFeed(path).register_commits("mirror") == 5

    # 旧审计仍然逐条读取和确认同一段历史（冲突期间的删除、重建也各是一条）。
    audit_events = admin.read("audit")
    assert [e["key"] for e in audit_events] == [
        "route/old", "route/old", "route/old", "route/new", "route/old"]
    assert len(audit_events) == 5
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

## 在线搬迁主库（managed relocation）

主库文件可以在 ChangeFeed 持续服务期间迁到另一块磁盘，全程由源库提供读写。控制文件放在不会被迁走的位置，记录当前主库路径与搬迁进度；业务进程始终用控制文件重开，切换后自动跟随新主库，不再访问旧路径，也不会在旧路径重建空库。

首次启用时传入**已存在**的 ChangeFeed 库 `source`，以后只带 `control_path` 重开即可；路径参数接受字符串或 `os.PathLike`，控制文件、源库、目标库是三个互异的普通文件路径，可位于不同本地磁盘。未纳入管理的调用方仍可直接 `ChangeFeed(path, clock=...)` 原地打开旧库，旧用法完全保留。

- `start_relocation(destination)`：开始一次搬迁，目标必须是尚不存在的文件，返回不透明票据。同一控制文件同时只允许一项在途搬迁；在途期间对同一目标重试返回原票据，换目标、目标已存在或参数非法抛 `ValueError`。搬迁开始即在源库安装变更捕获，此后的每次已提交业务变化都进入追加中继日志，写入只落在源库盘，**不要求目标盘可用**。
- `step_relocation(ticket, *, row_limit=64)`：推进一步，返回 `(moved, ready)`。`row_limit` 是 1–256 的非布尔整数；`moved` 是本步实际搬运的业务行数（初次复制、改写、删除都计入，同一行可合并），内部控制记录与 SQLite 自增水位不计行数；一步至多搬运 `row_limit` 行，启动与切换都不批量转移业务行。进程退出后用同一票据续跑已提交进度；目标盘暂时拒写或进程在一步中退出，用同一票据重试即可。没有新的源库变更且磁盘可用时，反复推进必然收敛到 `ready=True`。两步之间旧接口照常读写、领取、确认、回收和结束装载。
- `activate_relocation(ticket)`：在切换点持源库写锁重新判断目标是否接齐。落后就返回 `None` 且源库继续服务，可继续 `step_relocation` 追平后再激活；即使 KV、事件与变更水位都没变，只要目标漏了确认、领取完成或其他任何已提交状态，激活就会暂缓。成功激活返回目标绝对路径，源文件与目标文件都保留，供运维下线旧盘。未知票据抛 `KeyError`，真实 SQLite/文件错误照常抛给调用方。

搬迁保留目标的全部语义：旧值、事件空洞与事务分组（`commit_tail`）、日志已回收为空时的历史水位、活动装载及其票据、全部消费者确认、并行领取/完成与原有时钟期限、观察票据及其冲突状态。回滚的业务事务对源库和目标库都不留痕迹。切换提交后若调用方没收到返回（进程失联），重开即已使用目标库，对同一票据再激活仍返回同一路径，不会回退到旧库；发布前失败则主库不变，源库仍可写入，再次追平后才能激活。已激活或未知票据不能再 `step_relocation`（抛 `KeyError`）。

```python
from pathlib import Path
from tempfile import TemporaryDirectory
from changefeed import ChangeFeed

with TemporaryDirectory() as tmp:
    tmp = Path(tmp)
    source = tmp / "old-disk" / "state.db"
    control = tmp / "control.db"          # 放在不会被迁走的位置
    target = tmp / "new-disk" / "state.db"
    source.parent.mkdir(); target.parent.mkdir()

    feed = ChangeFeed(source)             # 既有的旧库照常创建/服务
    feed.register("audit")
    feed.put("route/a", b"A")

    # 首次启用：短暂停掉旧客户端后，所有进程都改用 managed 重开。
    managed = ChangeFeed.managed(control, source=source)
    ticket = managed.start_relocation(target)

    # 分批推进；期间业务始终落在源库，目标盘不可用也不影响写入。
    while True:
        moved, ready = managed.step_relocation(ticket, row_limit=64)
        if ready:
            break

    # 运维在追平期间又产生了确认：激活会因为目标尚未接齐而暂缓。
    feed.acknowledge("audit", 1)
    assert managed.activate_relocation(ticket) is None
    assert managed.active_path() == str(source.resolve())   # 仍是源库服务

    # 继续把新提交的状态搬过去，再次激活。
    while True:
        _, ready = managed.step_relocation(ticket)
        if ready:
            break
    new_primary = managed.activate_relocation(ticket)
    assert new_primary == str(target.resolve())

    # 切换前已经打开的对象也只会访问新主库；旧路径不会被重建为空库。
    assert managed.get("route/a") == b"A"
    assert managed.active_path() == str(target.resolve())

    # 确认无误后运维才能卸下旧盘（删除源文件后旧对象继续在新库工作）。
    for suffix in ("", "-wal", "-shm"):
        stale = Path(str(source) + suffix)
        if stale.exists():
            stale.unlink()
    assert managed.put("route/b", b"B") == 2
    assert ChangeFeed.managed(control).get("route/b") == b"B"
```

Python 3.9+，仅标准库。样例使用临时数据库。运行：python3 -m unittest discover -s tests -v；python3 demo.py。
