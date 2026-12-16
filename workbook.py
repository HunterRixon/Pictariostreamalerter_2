"""Populate the two styled sheets in template.xlsx. No Excel installation needed."""
import os
import re
import textwrap
from collections import defaultdict
from copy import deepcopy
from datetime import datetime, timezone
from pathlib import Path
from xml.etree import ElementTree as ET
from zipfile import ZIP_DEFLATED, ZipFile

TEMPLATE = Path(__file__).with_name("template.xlsx")
MAIN = "http://schemas.openxmlformats.org/spreadsheetml/2006/main"
ET.register_namespace("x", MAIN)
X = "{" + MAIN + "}"
DAY = 86400
EPOCH = 25569  # Excel date serial for 1970-01-01 in the default 1900 calendar.
CHANNEL = re.compile(r"[A-Za-z0-9_-]{1,100}")
INVALID = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\ud800-\udfff\ufffe\uffff]")


def _put(cell, value, formula=None):
    """Incoming text stays literal, even when it begins with '='."""
    for child in list(cell):
        cell.remove(child)
    cell.attrib.pop("t", None)
    if value is None:
        return
    if isinstance(value, str):
        cell.set("t", "inlineStr")
        ET.SubElement(ET.SubElement(cell, X + "is"), X + "t").text = INVALID.sub("", value)
    else:
        if formula:
            ET.SubElement(cell, X + "f").text = formula
        ET.SubElement(cell, X + "v").text = str(value)


def _append(data, style_row, number, values, formulas=None):
    row = deepcopy(style_row)
    row.set("r", str(number))
    for cell, value in zip(row, values, strict=True):
        col = cell.get("r")[0]  # Both template sheets end before column Z.
        cell.set("r", f"{col}{number}")
        _put(cell, value, (formulas or {}).get(col))
    data.append(row)
    return row


def _local(seconds, zone):
    dt = datetime.fromtimestamp(seconds, zone)
    return EPOCH + (seconds + dt.utcoffset().total_seconds()) / DAY


def _streams(sheet, rows, zone):
    data = sheet.find(X + "sheetData")
    header, *styles = data
    del data[1:]
    _put(header[12], f"Start ({zone.key})")
    _put(header[13], f"End ({zone.key})")
    for n, item in enumerate(rows, 2):
        start, end = item["started"], item["ended"]
        values = [
            item["channel"], EPOCH + start / DAY, EPOCH + end / DAY,
            EPOCH + start // DAY, EPOCH + end // DAY,
            (start % DAY) / DAY, (end % DAY) / DAY, (end - start) / DAY,
            item["title"], item["category"], item["peak"], item["average"],
            _local(start, zone), _local(end, zone), item["notes"],
        ]
        formulas = {
            "D": f"INT(B{n})", "E": f"INT(C{n})",
            "F": f"MOD(B{n},1)", "G": f"MOD(C{n},1)", "H": f"C{n}-B{n}",
        }
        row = _append(data, styles[n % 2], n, values, formulas)
        for value, width in [(values[8], 35), (values[9], 17), (values[14], 35)]:
            if value and len(textwrap.wrap(value, width)) > 1:
                # Let Excel fit wrapped text automatically.
                row.attrib.pop("ht", None)
                row.attrib.pop("customHeight", None)
                break
    if rows:
        sheet.insert(list(sheet).index(data) + 1,
                     ET.Element(X + "autoFilter", ref=f"A1:O{len(rows) + 1}"))


def _summary(sheet, rows):
    data = sheet.find(X + "sheetData")
    even, odd, total = data[-3:]
    del data[-3:]
    if not rows:
        _append(data, even, 6, ["No completed streams", 0, None, None])
        return

    by_name = defaultdict(list)
    names = {}
    for item in rows:
        key = item["channel"].lower()
        names[key] = item["channel"]
        by_name[key].append(item["ended"] - item["started"])
    last = len(rows) + 1
    channels = "Streams!$A$2:$A$" + str(last)
    times = "Streams!$H$2:$H$" + str(last)
    for n, key in enumerate(sorted(by_name), 6):
        count, days = len(by_name[key]), sum(by_name[key]) / DAY
        formulas = {
            "C": f"COUNTIFS({channels},B{n})",
            "D": f"SUMIFS({times},{channels},B{n})",
            "E": f"D{n}/C{n}",
        }
        _append(data, odd if n % 2 else even, n, [names[key], count, days, days / count], formulas)
    n = len(by_name) + 6
    days = sum(map(sum, by_name.values())) / DAY
    _append(data, total, n, ["All streamers", len(rows), days, days / len(rows)], {
        "C": f"SUM(C6:C{n-1})", "D": f"SUM(D6:D{n-1})", "E": f"D{n}/C{n}",
    })


def export_book(path, rows, zone):
    """Replace the previous snapshot only once the entire new ZIP is on disk."""
    tmp = path.with_suffix(".xlsx.tmp")
    try:
        with ZipFile(TEMPLATE) as source, tmp.open("wb") as output:
            with ZipFile(output, "w", ZIP_DEFLATED) as target:
                for name in source.namelist():
                    part = source.read(name)
                    if name in ("xl/worksheets/sheet1.xml", "xl/worksheets/sheet2.xml"):
                        sheet = ET.fromstring(part)
                        if name.endswith("sheet1.xml"):
                            _streams(sheet, rows, zone)
                        else:
                            _summary(sheet, rows)
                        part = ET.tostring(sheet, encoding="utf-8", xml_declaration=True)
                    target.writestr(name, part)
            output.flush()
            os.fsync(output.fileno())
        os.replace(tmp, path)
    finally:
        tmp.unlink(missing_ok=True)


def _timestring(value):
    if isinstance(value, float):
        return round((value - EPOCH) * DAY)
    dt = datetime.strptime(value.strip(), "%Y-%m-%d %H:%M:%S UTC")
    return int(dt.replace(tzinfo=timezone.utc).timestamp())


def read_history(path):
    """Read only A:C from a user-supplied copy of the old UTC spreadsheet."""
    def xml(book, name):
        if book.getinfo(name).file_size > 32 * 1024 * 1024:
            raise ValueError("History worksheet is too large")
        raw = book.read(name)
        if b"<!DOCTYPE" in raw or b"<!ENTITY" in raw:
            raise ValueError("Unsupported XML declarations in workbook")
        return ET.fromstring(raw)

    with ZipFile(path) as book:
        prop = xml(book, "xl/workbook.xml").find(X + "workbookPr")
        if prop is not None and prop.get("date1904") in ("1", "true"):
            raise ValueError("Use the Excel 1900 date system")
        strings = []
        if "xl/sharedStrings.xml" in book.namelist():
            strings = ["".join(s.itertext()) for s in xml(book, "xl/sharedStrings.xml")]
        data = xml(book, "xl/worksheets/sheet1.xml").find(X + "sheetData")
    result = []
    verified = False
    for row in data:
        values = {}
        for cell in row:
            col = cell.get("r", "").rstrip("0123456789")
            if col not in ("A", "B", "C"):
                continue
            value = cell.findtext(X + "v")
            kind = cell.get("t", "n")
            if kind == "inlineStr":
                value = "".join(cell.find(X + "is").itertext())
            elif value is not None and kind == "s":
                value = strings[int(value)]
            elif value and kind == "n":
                value = float(value)
            values[col] = value
        if not any(values.values()):
            continue
        a, b, c = (values.get(key) for key in "ABC")
        if not verified:
            if (a, b, c) != ("Streamer", "Started", "Ended"):
                raise ValueError("Expected Streamer, Started, Ended in A1:C1")
            verified = True
            continue
        try:
            start, end = _timestring(b), _timestring(c)
            if not CHANNEL.fullmatch(a) or not 0 <= start < end < 253402214400:
                raise ValueError
        except (TypeError, AttributeError, ValueError, OverflowError):
            raise ValueError(f"Invalid streamer or UTC times in row {row.get('r')}") from None
        result.append((a, start, end))
    if not verified:
        raise ValueError("Missing history headings")
    return result
