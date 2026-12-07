function onEdit(e) {
  const sheetName = "Properties_Offer_Tracker_Template";

  const dateColumn = 1;
  const addressColumn = 3;
  const reminderDays = 15;
  const DATE_SENT_COLUMN = 10;
  const STATUS_COL = 11;
  const HEADER_ROW = 1;

  const range = e.range;
  const sheet = range.getSheet();

  if (sheet.getName() !== sheetName) return;

  const row = range.getRow();
  const col = range.getColumn();
  const value = range.getValue();

  if (col === STATUS_COL && row > HEADER_ROW) {
    const status = (e.value || "").toString().trim();
    const lastCol = sheet.getLastColumn();

    // ✅ RESUBMIT — preserves hyperlinks and notes
    if (status === "Resubmit") {
      const lastRow = sheet.getLastRow();
      const sourceRange = sheet.getRange(row, 1, 1, lastCol);
      const destRange = sheet.getRange(lastRow + 1, 1, 1, lastCol);

      sourceRange.copyTo(destRange); // ✅ Keeps links + notes
      destRange.setBackground("#39FF14"); // Neon green

      sheet.deleteRow(row);
      return;
    }

    // 📦 AUTO-ARCHIVE STP
    if (status === "STP") {
      const rowData = sheet.getRange(row, 1, 1, lastCol).getValues();
      const archiveSTP = SpreadsheetApp.getActiveSpreadsheet().getSheetByName("Archive_STP");
      if (!archiveSTP) return;

      sheet.deleteRow(row);
      archiveSTP.appendRow(rowData[0]);
      return;
    }

    // ⛔ DO NOT RESUBMIT — whole row (links, comps, formatting) to Do_Not_Resubmit
    if (status === "Do Not Resubmit") {
      const ss = SpreadsheetApp.getActiveSpreadsheet();
      let dnr = ss.getSheetByName("Do_Not_Resubmit");
      if (!dnr) {
        // First time: create the tab at the bottom with the tracker's header row
        dnr = ss.insertSheet("Do_Not_Resubmit", ss.getNumSheets());
        sheet.getRange(HEADER_ROW, 1, 1, lastCol).copyTo(dnr.getRange(1, 1, 1, lastCol));
        for (let c = 1; c <= lastCol; c++) dnr.setColumnWidth(c, sheet.getColumnWidth(c));
        dnr.setFrozenRows(1);
      }
      const sourceRange = sheet.getRange(row, 1, 1, lastCol);
      const destRange = dnr.getRange(dnr.getLastRow() + 1, 1, 1, lastCol);

      sourceRange.copyTo(destRange); // ✅ Keeps links, comps + formatting
      // Only delete once the copy is really there
      if (destRange.getCell(1, addressColumn).getDisplayValue() !==
          sheet.getRange(row, addressColumn).getDisplayValue()) return;

      sheet.deleteRow(row);
      return;
    }

    // 🏆 AUTO-ARCHIVE CLOSED
    if (status === "Closed") {
      const rowData = sheet.getRange(row, 1, 1, lastCol).getValues();
      const archiveClosed = SpreadsheetApp.getActiveSpreadsheet().getSheetByName("Archive_Closed");
      if (!archiveClosed) return;

      sheet.deleteRow(row);
      archiveClosed.appendRow(rowData[0]);
      return;
    }
  }

  // 🔔 FOLLOW-UP REMINDER LOGIC
  if (col === dateColumn && value instanceof Date) {
    const address = sheet.getRange(row, addressColumn).getValue();
    const reminderDate = new Date(value);
    reminderDate.setDate(reminderDate.getDate() + reminderDays);

    ScriptApp.newTrigger("sendReminder")
      .timeBased()
      .at(reminderDate)
      .create();

    PropertiesService.getScriptProperties().setProperty(
      "reminderData_" + reminderDate.getTime(),
      JSON.stringify({ row, address, reminderDate })
    );
  }

  // 🔒 LOCK DATE SENT LOGIC
  if (col === DATE_SENT_COLUMN && row > 1 && value instanceof Date) {
    const protection = range.protect().setDescription("Locked Date Sent");
    protection.removeEditors(protection.getEditors());
    protection.addEditor(Session.getEffectiveUser().getEmail());
  }
}