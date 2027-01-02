#!/usr/bin/env python3
"""tamper.py <directory of traces> <directory>: copies of traces that validate, each with one
recorded observation changed, one event removed, or two events swapped (CHANGES below), in the
first run of the scenario that has such an event. Negative controls: the validation has to
refuse every one of them, or a check has no teeth."""
import json, sys
from pathlib import Path

traces, out = Path(sys.argv[1]), Path(sys.argv[2])
out.mkdir(parents=True, exist_ok=True)

class Absent(Exception):
    pass

def first(name, pred=lambda e: True):
    def find(events):
        for t in sorted(events):
            for i, e in enumerate(events[t]):
                if e["event"] == name and pred(e):
                    return events[t], i
        raise Absent(name)
    return find

def put(name, field, value, pred=lambda e: True):
    """The first such event says `value`, or `value` of what it said."""
    def change(events):
        es, i = first(name, pred)(events)
        old = es[i][field]
        new = value(old) if callable(value) else value
        assert new != old, (name, field, old)
        es[i][field] = new
    return change

def flip(name, field, pred=lambda e: True):
    return put(name, field, lambda v: not v, pred)

def add(name, field, n=1, pred=lambda e: True):
    return put(name, field, lambda v: v + n, pred)

def remove(name, pred=lambda e: True):
    def change(events):
        es, i = first(name, pred)(events)
        del es[i]
    return change

def swap(name, pred=lambda e: True):
    """The event and the next one of its thread, in each other's place."""
    def change(events):
        es, i = first(name, pred)(events)
        a, b = es[i], es[i + 1]
        a["start"], a["end"], b["start"], b["end"] = b["start"], b["end"], a["start"], a["end"]
        es[i], es[i + 1] = b, a
    return change

ok = lambda e: e["ok"]
got = lambda e: e["msg"] != -1

CHANGES = {
    # the queue
    "queue_race": {
        "link-lost": flip("SendLink", "ok", ok),
        "swing-lost": flip("SendSwing", "ok", ok),
        "take-lost": flip("TryTake", "ok", ok),
        "help-missing": remove("TailHelp"),
        "link-after-swing": swap("SendLink", ok),
        "head-other": add("TryHead", "head"),
        "next-other": put("TryNext", "next", lambda v: -1 if v != -1 else 1),
        "answer-other": add("OpReturn", "msg", 1, got),
        "answer-twice": put("OpReturn", "msg", lambda v: 1 if v != 1 else 2, got),
    },
    # a bounded channel and its wait lists
    "full": {
        "slot-lost": flip("LenTake", "ok", ok),
        "slot-missing": remove("LenTake"),
        "len-other": add("LenLoad", "len"),
        "given-other": add("LenGive", "len"),
        "count-other": add("RegCount", "count"),
        "ticket-other": add("RegTicket", "ticket"),
        "entry-other": put("RegSlot", "e", lambda e: [9, 9]),
        "slot-taken": flip("RegTake", "ok", ok),
        "still-waits": flip("RegState", "waits"),
        "nobody-waits": put("NoCount", "count", 0, lambda e: e["count"] > 0),
        "scan-other": put("NoSlot", "e", lambda e: [] if e else [9, 9]),
        "entry-kept": flip("EntryTake", "ok", ok),
        "wake-lost": flip("NoTry", "ok", ok),
        "wake-missing": remove("WakeUnpark"),
        "woken-early": flip("WaitState", "waits", lambda e: e["waits"]),
        "park-missing": remove("WaitPark"),
        "ended-early": flip("DiscLoad", "disc"),
    },
    # a rendezvous
    "rendezvous": {
        "ticket-other": add("Ticket", "ticket"),
        "taken-other": add("TakenAdd", "taken"),
        "taken-early": add("TakenLoad", "taken", 1, lambda e: e["taken"] == 0),
        "end-late": swap("DiscStore"),
    },
    # the futures
    "rendezvous_tasks": {
        "waker-bits": put("WakeOr", "bits", lambda b: b ^ 2),
        "waker-had": flip("WakeAnd", "had"),
        "cell-bits": put("CellTake", "bits", lambda b: b ^ 1),
        "not-woken": flip("OpPoll", "woken", lambda e: e["woken"]),
        "polled-woken": flip("BeginPoll", "woken"),
        "waker-other": add("WakeWake", "w"),
        "task-other": put("WakeWake", "p", lambda p: "nobody"),
        "wake-missing": remove("WakeWake"),
        "cancel-lost": flip("Cancel", "ok"),
        "drop-missing": remove("OpDrop"),
    },
    # select!
    "select_mixed": {
        "empty-other": put("EmptyNext", "next", lambda v: -1 if v != -1 else 1),
        "entry-other": put("UnSlot", "e", lambda e: [] if e else [9, 9]),
        "unregister-missing": remove("UnCount"),
        "cancel-lost": flip("Cancel", "ok"),
    },
    "late_select": {
        "all-woken": remove("NaStore"),
    },
    # the ends of a channel
    "late_end": {
        "store-missing": remove("NaStore"),
    },
    "gone": {
        "still-receivers": flip("GoneLoad", "gone", lambda e: e["gone"]),
        "last-receiver": add("RxCount", "count"),
        "gone-late": swap("GoneStore"),
    },
    "late_deadline": {
        "deadline-ahead": flip("WaitClock", "over", lambda e: e["over"]),
        "answer-other": put("OpReturn", "res", "end", lambda e: e["res"] == "timeout"),
    },
    # after and tick
    "tick_tasks": {
        "due-other": add("DueLoad", "due"),
        "swap-lost": flip("TakeSwap", "ok", ok),
        "timer-missing": remove("Fire"),
        "timer-other": add("Fire", "at"),
        "not-woken": flip("OpPoll", "woken", lambda e: e["woken"]),
        "message-other": add("OpReturn", "msg", 1, got),
    },
    "after": {
        "read-too-late": put("ClockRead", "now", lambda n: n + 10_000_000),
        "swap-missing": remove("TakeSwap"),
        "sleep-missing": remove("Sleep"),
        "message-early": add("OpReturn", "msg", -1, got),
        "ended": put("OpReturn", "res", "end", lambda e: e["res"] == "none"),
    },
}

def tamper(scenario, name, change):
    for src in sorted(traces.glob(f"{scenario}-*.json")):
        trace = json.loads(src.read_text())
        try:
            change(trace["events"])
        except Absent:
            continue
        (out / f"{src.stem}.{name}.json").write_text(json.dumps(trace, separators=(",", ":")) + "\n")
        return
    sys.exit(f"tamper.py: no run of {scenario} has an event for {name}")

for scenario, changes in CHANGES.items():
    for name, change in changes.items():
        tamper(scenario, name, change)
print(f"{sum(map(len, CHANGES.values()))} tampered copies of traces of {len(CHANGES)} scenarios")
