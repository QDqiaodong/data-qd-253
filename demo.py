from pathlib import Path
from tempfile import TemporaryDirectory
from changefeed import ChangeFeed


def main():
    with TemporaryDirectory() as tmp:
        path = Path(tmp) / "state.db"; feed = ChangeFeed(path); feed.register("indexer")
        feed.put("route", b"blue"); feed.put("route", b"green")
        events = feed.read("indexer", limit=1)
        print(f"首次读取 seq={events[0]['seq']}，变更 {events[0]['old']} → {events[0]['new']}")
        feed.acknowledge("indexer", events[0]["seq"])
        print(f"确认前缀后可回收 {feed.prune()} 条；剩余 seq={[e['seq'] for e in feed.read('indexer')]}")
        reopened = ChangeFeed(path); reopened.delete("route")
        event = reopened.read("indexer")[-1]
        assert event["operation"] == "delete" and event["old"] == b"green"
        print(f"重开后删除仍可消费：seq={event['seq']}，旧值={event['old']}")

if __name__ == "__main__": main()
