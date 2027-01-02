#!/usr/bin/env python3
"""coverage.py <directory of validation logs> <traces dir>: which steps of the models real runs
of the instrumented code took, written to trace-coverage.md beside this file.

A step (a label of base.tla or clock.tla and the event that records it) counts once a trace
that the validation accepted from its first event to its last (a PASS of
../spec/validate.sh, whose logs are read here) has it. The events are those of
../spec/Trace.tla and ClockTrace.tla, read from their text; the labels with no event are the
model's bookkeeping (LocalLabels), which has no operation in the code to observe."""
import re, sys
from pathlib import Path

here = Path(__file__).resolve().parent
spec = here.parent / "spec"
logs, traces = Path(sys.argv[1]), Path(sys.argv[2])
read = lambda name: (spec / name).read_text()

def labels(text):
    return re.findall(r'"([a-z0-9_]+)"', text)

def sets(module, name):
    """The labels of a set `name == {...} \\cup ...` of a module."""
    m = re.search(r"^%s ==(.*?)(?=^\S)" % name, read(module), re.S | re.M)
    out = set(labels(m.group(1)))
    for other in re.findall(r"\b(DiscLabels|Uncounts)\b", m.group(1)):
        out |= sets(module, other)
    return out

# The steps of base.tla: Trace.tla's Seen, one arm an event.
trace = read("Trace.tla")
seen = trace[trace.index("Seen(t) =="):trace.index("Answers(t) ==")]
steps = {}
for name, body in re.findall(r'e\.event = "(\w+)"\s*->(.*?)(?=\n *\[\]|\Z)', seen, re.S):
    found = set()
    for at in re.findall(r"at\(\{([^}]*)\}\)", body):
        found |= set(labels(at))
    if "at(Uncounts)" in body:
        found |= sets("Trace.tla", "Uncounts")
    steps[name] = found
steps |= {"OpStart": {"idle"}, "OpPoll": {"pending"}, "OpDrop": {"pending"}, "OpReturn": {"op_end"}}
main = {(e, l) for e, ls in steps.items() for l in ls}
clock = {("DueLoad", l) for l in sets("ClockTrace.tla", "Loads")} | \
        {("ClockRead", l) for l in sets("ClockTrace.tla", "Reads")} | \
        {("TakeSwap", "tk_swap"), ("Sleep", "wt_sleep"), ("Fire", "timer"), ("OpStart", "idle"),
         ("OpPoll", "pending"), ("OpReturn", "op_end")}

# What the accepted traces reached.
passed, reached = [], {}
for log in sorted(logs.glob("trace-*.log")):
    text = " ".join(log.read_text().split())
    m = re.search(r'<<\s*"reached",\s*(\d+),\s*"of",\s*(\d+)', text)
    name = log.stem.removeprefix("trace-")
    if not m or m.group(1) != m.group(2) or not (traces / f"{name}.json").exists():
        continue
    passed.append(name)
    is_clock = (traces / f"{name}.json").read_text().startswith('{"clock":')
    pairs = re.search(r'<<\s*"seen",\s*\{(.*?)\}\s*>>', text)
    for event, label in re.findall(r'\\"(\w+)\\" \\"(\w+)\\"', pairs.group(1)) if pairs else []:
        reached.setdefault((is_clock, event, label), set()).add(name.rsplit("-", 1)[0])

NOTE = {  # events whose value the operation fixes, or that show the step alone
    "DiscStore": "stores `true`", "GoneStore": "stores `true`", "WakeUnpark": "gives the token",
    "WakeWake": "wakes the task; the next `OpPoll` shows it", "OpDrop": "the future is dropped",
    "WaitPark": "returned: a token was there", "Sleep": "returned: the instant passed",
}
FIELDS = {}  # the fields each event is compared on, from the trace modules
for name, body in re.findall(r'e\.event = "(\w+)"\s*->(.*?)(?=\n *\[\]|\Z)', trace[trace.index("Seen(t) =="):], re.S):
    FIELDS.setdefault(name, set()).update(re.findall(r"\be\.(\w+)", body))
ctrace = read("ClockTrace.tla")
for name, body in re.findall(r'e\.event = "(\w+)"\s*->(.*?)(?=\n *\[\]|\Z)', ctrace[ctrace.index("Match(t) =="):], re.S):
    FIELDS.setdefault("clock " + name, set()).update(re.findall(r"\be\.(\w+)", body))
FIELDS["OpStart"] = {"op", "c", "v"}; FIELDS["clock OpStart"] = {"op", "deadline"}
FIELDS["OpReturn"] = {"msg", "res"}; FIELDS["clock OpReturn"] = {"msg", "res"}
for k in list(FIELDS):
    if k.split()[-1] in ("SendTail", "SendNext", "TryHead", "TryTail", "TryNext", "EmptyHead",
                         "EmptyTail", "EmptyNext", "GoneLoad", "DiscLoad", "LenLoad", "LenGive",
                         "Ticket", "TakenLoad", "TakenAdd", "TxCount", "RxCount"):
        FIELDS[k] |= {"c"}

rows, covered = [], 0
for is_clock, all_steps in ((False, main), (True, clock)):
    for event, label in sorted(all_steps):
        by = sorted(reached.get((is_clock, event, label), ()))
        covered += bool(by)
        fields = sorted(FIELDS.get(("clock " if is_clock else "") + event, set()) - {"l", "c", "w", "p"}) \
            if not is_clock or event != "OpPoll" else ["w", "woken"]
        shown = ", ".join(fields) or NOTE.get(event, "-")
        rows.append((is_clock, event, label, by, shown))
total = len(main) + len(clock)
missing = [(c, e, l) for c, e, l, by, _ in rows if not by]

BUGS = [  # each scenario of ../modeling-brief.md and finding of ../defect-ledger.json
    ("CH-1, send_async pends with room", "room"), ("CH-2, a rendezvous ack wakes the wrong send", "ack"),
    ("CH-3, a wait polled with a new waker", "waker"), ("CH-4, a clock's wait polled with a new waker", "clock_waker"),
    ("CH-8, values kept after the last receiver", "kept"),
    ("CH-11, a recv waits for a message that another took", "taken_recv"),
    ("CH-11 for a recv_async", "taken_async"),
    ("a send between a registration and the recheck", "late_send"), ("room, and the end, between them", "late_full"),
    ("the end between a registration and the recheck", "late_end"), ("a deadline and a value, or the end", "late_deadline"),
    ("the futures: an end, a value taken, a drop after a wake", "late_tasks"),
    ("a wake that meets the registration of the waker", "deliver"), ("a registration that meets a wake", "waking"),
    ("a notifier's entry taken back by its owner", "stolen"), ("a wakeup passed on by a wait given up", "abandoned"),
    ("a slot taken over from an entry another list woke", "takeover"), ("two chunks of a wait list", "second_chunk"),
    ("a select! that ends between its registrations and its looks", "late_select"),
    ("a select! whose channels all ended", "ended_select"), ("a rendezvous value taken, the receivers gone", "late_ack"),
    ("the message of a clock due between two looks", "due_late"),
    ("two receivers of the same message of a clock", "swap_lost"),
]
CONTROL = {"room", "ack", "waker", "clock_waker", "kept", "taken_recv", "taken_async"}

lines = [f"Real coverage: {covered}/{total} ({100 * covered / total:.1f}%)" +
         ("" if covered / total >= 0.9 else " - below the 90% target"), "",
         f"Counted by `coverage.py` from the {len(passed)} traces that `../spec/validate.sh` accepted "
         "from their first event to their last. A step is a label of the model and the event of the "
         "code that records it; the traces come from runs of the instrumented copy of the crate "
         "(`run.sh`), never from a stand-in.", "",
         "## Actions", "",
         "`Compared` is what the event is checked against in the state before the step; an event "
         "with a fixed value says so.", "",
         "| Module | Event | Label | Status | Traces | Compared | Reason if not covered |",
         "|---|---|---|---|---|---|---|"]
REASON = {}
reasons = spec / "uncovered.txt"
if reasons.exists():
    for line in reasons.read_text().splitlines():
        if line.strip() and not line.startswith("#"):
            step, why = line.split(None, 1)
            REASON[step] = why.strip()
for is_clock, event, label, by, shown in rows:
    module = "clock" if is_clock else "base"
    status = "covered" if by else "not covered"
    named = ", ".join(by[:3]) + (f" and {len(by) - 3} more" if len(by) > 3 else "")
    lines.append(f"| {module} | {event} | `{label}` | {status} | {named} | {shown} | "
                 f"{'' if by else REASON.get(f'{module}:{event}:{label}', 'no recorded run reached it')} |")
local = sets("base.tla", "LocalLabels") if "LocalLabels ==" in read("base.tla") else set()
clocal = sets("ClockTrace.tla", "LocalLabels") - sets("ClockTrace.tla", "DiscLabels")
lines += ["", "Excluded: the labels that only move a thread through its own control flow "
          "(`LocalLabels` of `../spec/base.tla` and `../spec/ClockTrace.tla`), which touch nothing "
          "another thread can see and have no operation of the code to observe:", "",
          "- base: " + ", ".join(f"`{l}`" for l in sorted(local)),
          "- clock: " + ", ".join(f"`{l}`" for l in sorted(clocal)) +
          "; of a `tick` also those where the end is looked for, since a `tick` has none", "",
          "## Unobservable Fields", "",
          "| Field | Why it has no counterpart in the code |", "|---|---|",
          "| `err` | history: what must never happen, set by the model's own checks |",
          "| `vst`, `ret`, `given` | history: where each value is, which nodes were retired, which "
          "due times were given |",
          "| `lateV` | history: values linked by a send that looked at the flag before the last receiver went |",
          "| `loc[t].got`, `loc[t].live`, `loc[t].ready` | what a call has seen so far, kept by the model "
          "to check its answer |", "",
          "## Bug-Relevant Paths", "",
          "| Scenario or finding | Trace that reaches the trigger path | Reason if none |", "|---|---|---|"]
for what, scenario in BUGS:
    have = [n for n in passed if n.rsplit("-", 1)[0] == scenario]
    lines.append(f"| {what} | {', '.join(f'`{n}`' for n in have) if have else ''} | "
                 f"{'' if have else 'no accepted trace of ' + scenario} |")
(here / "trace-coverage.md").write_text("\n".join(lines) + "\n")
print(lines[0])
for c, e, l in missing:
    print(f"  not covered: {'clock' if c else 'base'}:{e}:{l}")
