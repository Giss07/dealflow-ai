"""
Row guard (row_guard.py, photo_folder_sync._guarded_write): a row moved out of
the tracker by the sheet's Apps Script at any moment of a worker write never
leaves a value in another property's row.

Run: python test_row_guard.py   (no network: the worksheet and Sheets API are fakes)
"""

import os
import re
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

FAILS = []


def check(label, cond, detail=""):
    print(f"  {'PASS' if cond else 'FAIL'}  {label}{(' — ' + str(detail)) if detail else ''}")
    if not cond:
        FAILS.append(label)


from row_guard import install_row_guard   # noqa: E402

HEADER = ["Date Entered", "Lead Source", "Address", "ARV", "Purchase Contract Price", "F", "G", "H", "I",
          "Sent Date", "Status (/Accepted/Rejected/Counter)", "Counter Price", "Counter Date", "Notes"]


def data_row(addr, status="Sent", notes=""):
    return ["12/1", "HUD", addr, "400000", "300000", "", "", "", "", "11/1", status, "", "", notes]


class FakeWorksheet:
    """A gspread worksheet over a list of rows. `on` holds callbacks fired at
    named moments so a test can delete a row (the Apps Script's move) there."""

    def __init__(self, rows):
        self.rows = [list(HEADER)] + [list(r) for r in rows]
        self.on = {}
        self.writes = []

    def _fire(self, moment):
        fn = self.on.pop(moment, None)
        if fn:
            fn()

    def move_out(self, row):                                 # what the onEdit script does
        del self.rows[row - 1]

    def get_all_records(self):
        return [dict(zip(HEADER, r)) for r in self.rows[1:]]

    def col_values(self, col):
        return [r[col - 1] for r in self.rows]

    def batch_get(self, ranges, value_render_option=None):
        self._fire("read")
        out = []
        for rng in ranges:
            m = re.fullmatch(r"([A-Z]+)(\d+)(?::([A-Z]+)(\d+))?", rng)
            col = ord(m.group(1)) - 64
            top, bottom = int(m.group(2)), int(m.group(4) or m.group(2))
            out.append([[self.rows[r - 1][col - 1]] if r <= len(self.rows) else [] for r in range(top, bottom + 1)])
        return out

    def update_cell(self, row, col, value):
        self._fire("write")
        while len(self.rows[row - 1]) < col:
            self.rows[row - 1].append("")
        self.rows[row - 1][col - 1] = value
        self.writes.append((row, col, value))
        self._fire("after_write")


def guarded(rows):
    ws = FakeWorksheet(rows)
    install_row_guard(ws, log=lambda m: ws.__dict__.setdefault("log", []).append(m))
    ws.get_all_records()                                   # the worker's snapshot
    return ws


ROWS = [data_row("1 Alpha St, Fresno, CA 93702"), data_row("2 Bravo St, Fresno, CA 93702"),
        data_row("3 Charlie St, Fresno, CA 93702"), data_row("4 Delta St, Fresno, CA 93702")]
STATUS, NOTES = 11, 14


def addr_at(ws, row):
    return ws.rows[row - 1][2]


def test_guard():
    print("\n=== A row moved out of the tracker at each moment of a write ===")
    ws = guarded(ROWS)
    ws.update_cell(4, STATUS, "Counter")                   # nothing moves
    check("no move: written where it was read", ws.rows[3][STATUS - 1] == "Counter" and addr_at(ws, 4).startswith("3 Charlie"))

    ws = guarded(ROWS)
    ws.move_out(2)                                         # Alpha moved out after the snapshot
    ws.update_cell(4, STATUS, "Counter")                   # the worker still thinks Charlie is row 4
    check("move before the write: Charlie found at row 3 and written there",
          ws.rows[2][STATUS - 1] == "Counter" and addr_at(ws, 3).startswith("3 Charlie"), ws.rows[2])
    check("…and Delta (now row 4) untouched", ws.rows[3][STATUS - 1] == "Sent", ws.rows[3])

    ws = guarded(ROWS)
    ws.on["write"] = lambda: ws.move_out(2)                # Alpha moves out between the check and the write
    ws.update_cell(4, NOTES, "[Counter $250,000]")
    charlie = next(r for r in ws.rows if r[2].startswith("3 Charlie"))
    delta = next(r for r in ws.rows if r[2].startswith("4 Delta"))
    check("move mid-write: the note ends up on Charlie", charlie[NOTES - 1] == "[Counter $250,000]", charlie)
    check("…and Delta's own Notes are put back", delta[NOTES - 1] == "", delta)

    rows = [list(r) for r in ROWS]
    rows[3][NOTES - 1] = "keep me"
    ws = guarded(rows)
    ws.on["write"] = lambda: ws.move_out(2)
    ws.update_cell(4, NOTES, "new note")
    delta = next(r for r in ws.rows if r[2].startswith("4 Delta"))
    check("…a non-empty value is put back exactly", delta[NOTES - 1] == "keep me", delta)

    ws = guarded(ROWS)
    ws.move_out(4)                                         # Charlie itself moved to Archive_STP / Do_Not_Resubmit
    ws.update_cell(4, STATUS, "Counter")
    check("the property itself moved out: write skipped, nobody else changed",
          all(r[STATUS - 1] == "Sent" for r in ws.rows[1:]) and any("no longer in the tracker" in m for m in ws.log), ws.log)

    ws = guarded(ROWS)
    ws.on["after_write"] = lambda: ws.move_out(2)          # move right after the write: value already in place
    ws.update_cell(4, STATUS, "Counter")
    charlie = next(r for r in ws.rows if r[2].startswith("3 Charlie"))
    delta = next(r for r in ws.rows if r[2].startswith("4 Delta"))
    check("move right after the write: Charlie keeps it, Delta unchanged",
          charlie[STATUS - 1] == "Counter" and delta[STATUS - 1] == "Sent", (charlie, delta))

    ws = guarded(ROWS)
    ws.update_cell(1, 15, "Alert Sent")                    # header write passes straight through
    check("header writes are not checked", ws.writes == [(1, 15, "Alert Sent")])

    ws = guarded(ROWS)
    ws.move_out(2)
    ws.move_out(2)                                         # two moves above
    ws.update_cell(5, STATUS, "Pending")
    check("two moves above: Delta found two rows up",
          next(r for r in ws.rows if r[2].startswith("4 Delta"))[STATUS - 1] == "Pending")


class FakeSheetsAPI:
    """sheets.spreadsheets().values().batchGet/batchUpdate over C and S columns."""

    def __init__(self, c, s):
        self.c, self.s = list(c), list(s)
        self.on_update = None

    def spreadsheets(self):
        return self

    def values(self):
        return self

    def batchGet(self, spreadsheetId, ranges, valueRenderOption=None):
        cols = [[[v] for v in self.c], [[v] if v else [] for v in self.s]]
        return type("X", (), {"execute": lambda _: {"valueRanges": [{"values": cols[0]}, {"values": cols[1]}]}})()

    def batchUpdate(self, spreadsheetId, body):
        def run(_):
            if self.on_update:
                fn, self.on_update = self.on_update, None
                fn()
            for d in body["data"]:
                row = int(re.search(r"(\d+)$", d["range"]).group(1))
                while len(self.s) < row:
                    self.s.append("")
                self.s[row - 1] = d["values"][0][0]
        return type("X", (), {"execute": run})()

    def move_out(self, row):
        del self.c[row - 1]
        del self.s[row - 1]


def test_photo_sync():
    print("\n=== Photo sync: links land on the right property ===")
    import photo_folder_sync as pfs
    c = ["Address", "1 Alpha St", "2 Bravo St", "3 Charlie St", "4 Delta St"]
    api = FakeSheetsAPI(c, ["Photos", "a-link", "", "", "d-link"])
    api.move_out(2)                                        # Alpha moved out while folders were being made
    pfs._guarded_write(api, [(3, "2 Bravo St", "B-LINK"), (4, "3 Charlie St", "C-LINK")])
    check("moved before the write: each link written at its property's new row",
          api.s[1] == "B-LINK" and api.s[2] == "C-LINK" and api.s[3] == "d-link", api.s)

    api = FakeSheetsAPI(c, ["Photos", "a-link", "", "", "d-link"])
    api.on_update = lambda: api.move_out(2)                # Alpha moves out during the write
    pfs._guarded_write(api, [(3, "2 Bravo St", "B-LINK"), (4, "3 Charlie St", "C-LINK")])
    check("moved during the write: nobody else's Photos value changed",
          api.c[3] == "4 Delta St" and api.s[3] == "d-link", list(zip(api.c, api.s)))
    check("…the two links are left for the next sync, not on the wrong rows",
          api.s[1] in ("", "B-LINK") and api.s[2] in ("", "C-LINK")
          and not (api.c[1] == "2 Bravo St" and api.s[1] == "C-LINK"), list(zip(api.c, api.s)))

    api = FakeSheetsAPI(c, ["Photos", "", "", "", ""])
    api.move_out(3)                                        # Bravo itself moved out
    pfs._guarded_write(api, [(3, "2 Bravo St", "B-LINK")])
    check("property moved out: no link written anywhere", api.s == ["Photos", "", "", ""], api.s)


if __name__ == "__main__":
    test_guard()
    test_photo_sync()
    print(f"\n=== {'ALL PASS' if not FAILS else str(len(FAILS)) + ' FAILED: ' + ', '.join(FAILS)} ===")
    sys.exit(1 if FAILS else 0)
