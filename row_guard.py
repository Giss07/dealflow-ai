"""
Row guard: every worker write to a tracker row checks that the row still holds
the property the worker read it as.

Why: the sheet's Apps Script (onEdit) moves a row out of the tracker the moment
its Status becomes STP, Closed, Do Not Resubmit or Resubmit — copy, then
deleteRow — so every row below it shifts up by one. The worker reads the sheet
once (get_all_records) and writes by row number later in the run; a move in
between would send the write to the next property's row.

How, for each write to data row R that the worker read as address A:
  1. Before: read column C around R and the target column's cells there
     (formulas kept). If C[R] isn't A any more, find A's row now; if A has left
     the tracker (moved to an archive tab), skip the write.
  2. Write.
  3. After: read C[R] again. If a move landed between steps 1 and 3, the value
     went into the row that slid up into R — put that row's own value back
     (read in step 1), find A again and write once more.

Only the column C label is compared (case and spacing ignored), the same text
get_all_records returns for the Address column.
"""

WINDOW = 3          # rows read on each side of the target: covers up to 3 moves mid-write
ADDRESS_COL = 3     # C


def norm(address):
    return " ".join(str(address or "").replace("\n", " ").split()).lower()


def find_row(column_c, want, near):
    """Row number (1-based) in column_c (list of C values from row 1) holding
    `want`, choosing the one closest to `near` when it appears more than once;
    None when it's gone."""
    rows = [i + 1 for i, v in enumerate(column_c) if i > 0 and norm(v) == want]
    if not rows:
        return None
    return min(rows, key=lambda r: (abs(r - near), -r))


def install_row_guard(sheet, log=print):
    """Wrap a gspread worksheet (the tracker) in place: get_all_records()
    remembers which address each row held, and update_cell() checks it as above.
    Header writes (row 1) and rows the worker never read pass straight through."""
    real_update = sheet.update_cell
    real_records = sheet.get_all_records
    expected = {}                                    # row the caller uses → norm(address) it read there

    def get_all_records(*args, **kwargs):
        records = real_records(*args, **kwargs)
        expected.clear()
        expected.update({i + 2: norm(r.get("Address", "")) for i, r in enumerate(records)})
        return records

    def col_letter(col):
        s = ""
        while col:
            col, rem = divmod(col - 1, 26)
            s = chr(65 + rem) + s
        return s

    def window(row, col):
        """({row: norm(C)}, {row: cell contents}) for row-WINDOW..row+WINDOW."""
        top, bottom = max(2, row - WINDOW), row + WINDOW
        c_vals = sheet.batch_get([f"C{top}:C{bottom}"])[0]
        cells = sheet.batch_get([f"{col_letter(col)}{top}:{col_letter(col)}{bottom}"],
                                value_render_option="FORMULA")[0]
        pick = lambda vals, i: (vals[i][0] if i < len(vals) and vals[i] else "")
        return ({top + i: norm(pick(c_vals, i)) for i in range(bottom - top + 1)},
                {top + i: pick(cells, i) for i in range(bottom - top + 1)})

    def locate(row, want):
        found = find_row(sheet.col_values(ADDRESS_COL), want, row)
        if found and found != row:
            log(f"  [ROW_GUARD] {want!r} moved from row {row} to row {found} — writing there")
        return found

    def guarded_update_cell(row, col, value):
        want = expected.get(row)
        if row <= 1 or not want:
            return real_update(row, col, value)
        target = row
        for attempt in (1, 2, 3):
            before_c, before_cells = window(target, col)  # usually the only check needed
            if before_c.get(target) != want:
                target = locate(row, want)
                if target is None:
                    log(f"  [ROW_GUARD] {want!r} (read at row {row}) is no longer in the tracker — "
                        f"write to column {col} skipped")
                    return None
                before_c, before_cells = window(target, col)
                if before_c.get(target) != want:         # moved again just now: try again
                    continue
            result = real_update(target, col, value)
            after = sheet.batch_get([f"C{target}"])[0]
            now_at_target = norm(after[0][0]) if after and after[0] else ""
            if now_at_target == want:
                return result
            # A move landed mid-write: `value` went into the row that is now at target.
            slid_from = next((r for r, a in before_c.items() if a == now_at_target and r != target), None)
            if slid_from is not None:
                real_update(target, col, before_cells.get(slid_from, ""))
                log(f"  [ROW_GUARD] row moved during the write to row {target}: restored "
                    f"{now_at_target!r}'s column {col}; retrying {want!r}")
                target = row                                  # re-check from scratch
            else:
                log(f"  [ROW_GUARD] ERROR row {target} changed during the write and its previous "
                    f"value can't be identified — check column {col} of row {target} ({now_at_target!r})")
                return None
        log(f"  [ROW_GUARD] ERROR {want!r}: rows kept moving — write to column {col} skipped")
        return None

    sheet.get_all_records = get_all_records
    sheet.update_cell = guarded_update_cell
    return sheet
