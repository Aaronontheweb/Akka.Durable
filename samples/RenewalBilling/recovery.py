"""Exercise actual Akka hosts using separate processes and SQLite databases."""
import json
import queue
import sqlite3
import subprocess
import tempfile
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent
DLL = ROOT / "bin/Debug/net11.0/RenewalBilling.dll"


class Host:
    def __init__(self, directory, mode):
        self.directory = Path(directory)
        self.mode(mode)
        self.start()

    def mode(self, value):
        draft = self.directory / "mode.next"
        draft.write_text(value)
        draft.replace(self.directory / "mode")

    def start(self):
        self.output = queue.Queue()
        self.log = []
        self.proc = subprocess.Popen(["dotnet", str(DLL), str(self.directory)], stdin=subprocess.PIPE,
                                     stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, bufsize=1)
        def collect(proc, out, log):
            for line in proc.stdout:
                log.append(line.rstrip())
                if line.startswith("@"):
                    out.put(line.strip()[1:])
            out.put(None)
        threading.Thread(target=collect, args=(self.proc, self.output, self.log), daemon=True).start()
        assert self.receive() == "ready"

    def receive(self):
        try:
            line = self.output.get(timeout=18)
        except queue.Empty:
            raise AssertionError(self.log[-25:])
        assert line is not None, self.log[-25:]
        return line

    def send(self, value):
        self.proc.stdin.write(value + "\n")
        self.proc.stdin.flush()
        answer = json.loads(self.receive())
        assert not (isinstance(answer, dict) and "error" in answer), answer
        return answer

    def scalar(self, query):
        with sqlite3.connect(self.directory / "outside.db") as db:
            return db.execute(query).fetchone()[0]

    def until(self, predicate, description, timeout=35):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if predicate():
                return
            time.sleep(.08)
        raise AssertionError((description, self.log[-20:]))

    def calls(self, operation):
        with sqlite3.connect(self.directory / "outside.db") as db:
            return db.execute("select count(*) from calls where operation=?", (operation,)).fetchone()[0]

    def acknowledged_row(self):
        # In the void-before-row case the row write is the only issued effect.
        with sqlite3.connect(self.directory / "actors.db") as db:
            return db.execute("select count(*) from journal where persistence_id='invoice-inv' and manifest=?",
                              ("durable-effect-acknowledged-v1",)).fetchone()[0] == 1

    def close(self):
        if self.proc.poll() is None:
            self.proc.kill()
            self.proc.wait(timeout=6)


def verify(case):
    with tempfile.TemporaryDirectory() as folder:
        mode = {"row gate": "hold-row", "void before row": "hold-row", "confirmed close": "unknown",
                "late webhook": "lost-paid", "restart with lost capture reply": "lost-paid"}[case]
        h = Host(folder, mode)
        try:
            assert h.send("issue inv") == {"IssuanceAccepted": True}
            if mode == "hold-row":
                h.until(lambda: h.calls("write-row"), "row attempted")
                assert h.send("status inv") == {"invoice":"Issued","intent":"Missing","flow":"NotStarted"}
                assert h.calls("confirm") == 0
                if case == "void before row":
                    assert h.send("void inv") == "Voided"
                h.mode("normal")
                h.until(lambda: h.scalar("select count(*) from invoice_rows") == 1, "row committed")
                if case == "void before row":
                    h.until(h.acknowledged_row, "row completion handled against the voided invoice")
                    assert h.send("issue inv")["IssuanceAccepted"]
                    assert h.send("status inv") == {"invoice":"Voided","intent":"Missing","flow":"NotStarted"}
                    assert h.calls("confirm") == 0
                    return
            else:
                expected = "pending" if mode == "unknown" else "captured"
                h.until(lambda: h.scalar("select count(*) from payments where status='" + expected + "'") == 1,
                        "processor independently recorded " + expected)
                assert h.send("void inv") == "PendingProcessorOutcome"
                assert h.send("void inv wrong-attempt") == "Refused"
                h.until(lambda: "Settling" in h.send("status inv")["flow"], "stop acknowledged")
                assert h.send("status inv")["invoice"] == "VoidPending"
                assert h.scalar("select count(*) from access") == 0
                if case == "confirmed close":
                    h.mode("close")
                    h.until(lambda: h.send("status inv") == {"invoice":"Voided","intent":"Closed","flow":"Closed"},
                            "provider closure releases held void")
                    assert h.scalar("select count(*) from payments where status='captured'") == 0
                    assert h.scalar("select count(*) from access") == 0
                    return
                if case == "late webhook":
                    assert h.send("webhook inv stale") == "sent"
                    assert h.send("status inv")["invoice"] == "VoidPending"
                    h.send("webhook inv")
                    h.send("webhook inv")
                else:
                    h.close()
                    h.mode("reveal")
                    h.start()
                    # Do not query or message the actors until the external entitlement appears.
            h.until(lambda: h.scalar("select count(*) from access where invoice='inv' and attempt='inv-1' and paid_through='2027-01-01'") == 1,
                    "paid service delivered without client intervention", timeout=55)
            h.until(lambda: h.send("status inv") == {"invoice":"Paid","intent":"Captured","flow":"Paid"}, "all participants settled")
            assert h.scalar("select count(*) from payments where status='captured' and cents=4900") == 1
            assert h.scalar("select count(*) from access") == 1
        finally:
            h.close()


def verify_interrupted_begin_ask(applied):
    with tempfile.TemporaryDirectory() as folder:
        fault = Path(folder) / ("lose-begin-reply" if applied else "lose-begin-command")
        fault.touch()
        h = Host(folder, "unknown")
        try:
            assert h.send("issue inv") == {"IssuanceAccepted": True}
            if applied:
                h.until(lambda: h.scalar("select count(*) from payments where attempt='inv-1' and status='pending'") == 1,
                        "the intent applied BeginCharge and started the processor attempt")
            h.until(lambda: h.send("status inv") == {
                "invoice": "Collecting", "intent": "Confirming" if applied else "Missing", "flow": "Beginning"
            }, "the workflow is asking for the charge")
            assert h.send("void inv") == "PendingProcessorOutcome"

            def workflow_writes(case_manifest):
                # The journal indexes the outer WfEvent union; its case manifest is in the message.
                with sqlite3.connect(Path(folder) / "actors.db") as db:
                    return db.execute(
                        "select count(*) from journal where persistence_id='card-collection-inv' "
                        "and manifest='durable-wf-event-v1' and instr(message, ?) > 0",
                        (case_manifest.encode("ascii"),)
                    ).fetchone()[0]

            h.until(lambda: workflow_writes("durable-wf-held-v1") == 1,
                    "the workflow accepted the void while the begin ask had no reply")
            assert workflow_writes("durable-wf-fact-v1") == 0
            h.close()
            if not applied:
                # Let a retry through if the workflow fails to act on the held void.
                fault.unlink()
            h.mode("close")
            h.start()

            h.until(lambda: h.send("status inv") == {"invoice": "Voided", "intent": "Closed", "flow": "Closed"},
                    "recovery settled the interrupted ask and the accepted void", timeout=55)
            expected_attempts = 1 if applied else 0
            assert h.scalar("select count(*) from payments where attempt='inv-1' and status='closed'") == expected_attempts
            assert h.scalar("select count(*) from payments") == expected_attempts
            if not applied:
                assert h.calls("confirm") == 0
            assert h.scalar("select count(*) from access") == 0
        finally:
            h.close()


def verify_pruned_outbox():
    with tempfile.TemporaryDirectory() as folder:
        (Path(folder) / "prune").touch()
        h = Host(folder, "lost-grant")
        try:
            h.send("issue inv")
            h.until(lambda: h.scalar("select count(*) from grant_calls") >= 3, "grant replayed after lost reply")
            seq = h.scalar("select min(seq) from grant_calls")

            def pruned():
                with sqlite3.connect(Path(folder) / "actors.db") as db:
                    return db.execute(
                        "select count(*) from journal where persistence_id=? and sequence_number=?",
                        ("invoice-inv", seq)).fetchone()[0] == 0

            h.until(pruned, "the journal record that issued the pending grant was pruned")
            h.close()
            old_attempt = h.scalar("select max(attempt) from grant_calls")
            (Path(folder) / "single-grant-attempt").touch()
            h.start()
            # Keep losing acknowledgments on the second host. More than one new attempt
            # proves the pending delivery kept its old policy after the registration changed.
            h.until(lambda: h.scalar("select max(attempt) from grant_calls") >= old_attempt + 2,
                    "saved retry policy still applies after pruning and restart", timeout=55)
            with sqlite3.connect(Path(folder) / "actors.db") as db:
                before = db.execute("select max(sequence_number) from journal where persistence_id='invoice-inv'").fetchone()[0]
            h.mode("normal")

            def acknowledged():
                with sqlite3.connect(Path(folder) / "actors.db") as db:
                    return db.execute(
                        "select count(*) from journal where persistence_id='invoice-inv' "
                        "and sequence_number>? and manifest='durable-effect-acknowledged-v1'", (before,)
                    ).fetchone()[0] > 0

            h.until(acknowledged, "the recovered grant was acknowledged")
            assert h.scalar("select count(distinct delivery) from grant_calls") == 1
            assert h.scalar("select count(*) from access where invoice='inv' and paid_through='2027-01-01'") == 1
            h.until(lambda: h.send("status inv")["flow"] == "Paid", "collection finished")
        finally:
            h.close()


if __name__ == "__main__":
    import sys
    for name in sys.argv[1:] or ["row gate", "void before row", "confirmed close", "late webhook",
                                 "restart with lost capture reply", "pruned outbox",
                                 "interrupted begin ask", "lost begin command"]:
        if name == "pruned outbox":
            verify_pruned_outbox()
        elif name in ("interrupted begin ask", "lost begin command"):
            verify_interrupted_begin_ask(applied=name == "interrupted begin ask")
        else:
            verify(name)
        print("PASS", name, flush=True)
