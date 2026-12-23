#!/usr/bin/env python3
"""Generates the .xlsx fixtures in this directory. Uses only the standard library.

The workbook XML is written by hand rather than through a spreadsheet library, so that each
fixture contains exactly the cell encodings under test: shared and inline strings, booleans,
errors, cached formula values, and date formats in both the 1900 and 1904 date systems.
All data is invented.

Run from this directory: python3 generate.py
"""

import gzip
import zipfile
from xml.sax.saxutils import escape

# Fixed timestamp so that regenerating produces identical files.
ZIP_DATE = (2026, 1, 1, 0, 0, 0)

CONTENT_TYPES = """<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">
<Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>
<Default Extension="xml" ContentType="application/xml"/>
<Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>
<Override PartName="/xl/styles.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.styles+xml"/>
<Override PartName="/xl/sharedStrings.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sharedStrings+xml"/>
{sheets}
</Types>"""

ROOT_RELS = """<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">
<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/>
</Relationships>"""

# Cell style indexes (the `s` attribute) used by the fixtures:
#   0: General
#   1: built-in 14, a date (m/d/yyyy)
#   2: built-in 22, a date and time (m/d/yy h:mm)
#   3: built-in 21, a time (h:mm:ss)
#   4: built-in 46, a duration ([h]:mm:ss)
#   5: custom 164, a date (yyyy-mm-dd)
STYLES = """<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<styleSheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">
<numFmts count="1"><numFmt numFmtId="164" formatCode="yyyy\\-mm\\-dd"/></numFmts>
<fonts count="1"><font><sz val="11"/><name val="Calibri"/></font></fonts>
<fills count="1"><fill><patternFill patternType="none"/></fill></fills>
<borders count="1"><border/></borders>
<cellStyleXfs count="1"><xf numFmtId="0" fontId="0" fillId="0" borderId="0"/></cellStyleXfs>
<cellXfs count="6">
<xf numFmtId="0" fontId="0" fillId="0" borderId="0" xfId="0"/>
<xf numFmtId="14" fontId="0" fillId="0" borderId="0" xfId="0" applyNumberFormat="1"/>
<xf numFmtId="22" fontId="0" fillId="0" borderId="0" xfId="0" applyNumberFormat="1"/>
<xf numFmtId="21" fontId="0" fillId="0" borderId="0" xfId="0" applyNumberFormat="1"/>
<xf numFmtId="46" fontId="0" fillId="0" borderId="0" xfId="0" applyNumberFormat="1"/>
<xf numFmtId="164" fontId="0" fillId="0" borderId="0" xfId="0" applyNumberFormat="1"/>
</cellXfs>
</styleSheet>"""


class Strings:
    """The shared strings table, built as cells reference it."""

    def __init__(self):
        self.values = []

    def index(self, value):
        if value not in self.values:
            self.values.append(value)
        return self.values.index(value)

    def xml(self):
        items = "".join(f"<si><t xml:space=\"preserve\">{escape(v)}</t></si>" for v in self.values)
        return (
            '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>\n'
            '<sst xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" '
            f'count="{len(self.values)}" uniqueCount="{len(self.values)}">{items}</sst>'
        )


def s(text):
    """A shared string cell."""
    return ("s", text)


def n(value, style=0):
    """A number cell, optionally with a number format."""
    return ("n", value, style)


def b(value):
    """A boolean cell."""
    return ("b", value)


def e(code):
    """An error cell, such as #N/A."""
    return ("e", code)


def f(formula, cached):
    """A formula cell with the value Excel saved. `cached` is another cell constructor."""
    return ("f", formula, cached)


def inline(*runs):
    """An inline string cell, made of rich text runs."""
    return ("inline", runs)


def cell_xml(ref, cell, strings):
    kind = cell[0]
    if kind == "s":
        return f'<c r="{ref}" t="s"><v>{strings.index(cell[1])}</v></c>'
    if kind == "n":
        style = f' s="{cell[2]}"' if cell[2] else ""
        return f'<c r="{ref}"{style}><v>{cell[1]}</v></c>'
    if kind == "b":
        return f'<c r="{ref}" t="b"><v>{1 if cell[1] else 0}</v></c>'
    if kind == "e":
        return f'<c r="{ref}" t="e"><v>{escape(cell[1])}</v></c>'
    if kind == "inline":
        runs = "".join(f'<r><t xml:space="preserve">{escape(r)}</t></r>' for r in cell[1])
        return f'<c r="{ref}" t="inlineStr"><is>{runs}</is></c>'
    if kind == "f":
        formula, cached = cell[1], cell[2]
        # A formula that produces text is stored with t="str" and the text itself.
        if cached[0] == "s":
            return f'<c r="{ref}" t="str"><f>{escape(formula)}</f><v>{escape(cached[1])}</v></c>'
        if cached[0] == "b":
            return f'<c r="{ref}" t="b"><f>{escape(formula)}</f><v>{1 if cached[1] else 0}</v></c>'
        if cached[0] == "e":
            return f'<c r="{ref}" t="e"><f>{escape(formula)}</f><v>{escape(cached[1])}</v></c>'
        style = f' s="{cached[2]}"' if cached[2] else ""
        return f'<c r="{ref}"{style}><f>{escape(formula)}</f><v>{cached[1]}</v></c>'
    raise ValueError(kind)


def sheet_xml(rows, strings):
    """`rows` maps 1-based row numbers to {column letters: cell}."""
    body = []
    for row_num in sorted(rows):
        cells = "".join(
            cell_xml(f"{col}{row_num}", cell, strings) for col, cell in rows[row_num].items()
        )
        body.append(f'<row r="{row_num}">{cells}</row>')
    return (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>\n'
        '<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
        f'<sheetData>{"".join(body)}</sheetData></worksheet>'
    )


def write_workbook(path, sheets, date1904=False, styles=STYLES):
    """`sheets` is a list of (name, state, rows), where state is "visible" or "hidden"."""
    strings = Strings()
    sheet_xmls = [sheet_xml(rows, strings) for _, _, rows in sheets]

    sheet_entries = "".join(
        f'<sheet name="{escape(name)}" sheetId="{i + 1}" r:id="rId{i + 1}"'
        + ("" if state == "visible" else f' state="{state}"')
        + "/>"
        for i, (name, state, _) in enumerate(sheets)
    )
    workbook = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>\n'
        '<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" '
        'xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">'
        f'<workbookPr{" date1904=\"1\"" if date1904 else ""}/>'
        f"<sheets>{sheet_entries}</sheets></workbook>"
    )

    n_sheets = len(sheets)
    workbook_rels = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>\n'
        '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
        + "".join(
            f'<Relationship Id="rId{i + 1}" '
            'Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" '
            f'Target="worksheets/sheet{i + 1}.xml"/>'
            for i in range(n_sheets)
        )
        + f'<Relationship Id="rId{n_sheets + 1}" '
        'Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/styles" '
        'Target="styles.xml"/>'
        + f'<Relationship Id="rId{n_sheets + 2}" '
        'Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/sharedStrings" '
        'Target="sharedStrings.xml"/>'
        "</Relationships>"
    )
    content_types = CONTENT_TYPES.format(
        sheets="\n".join(
            f'<Override PartName="/xl/worksheets/sheet{i + 1}.xml" '
            'ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>'
            for i in range(n_sheets)
        )
    )

    parts = [
        ("[Content_Types].xml", content_types),
        ("_rels/.rels", ROOT_RELS),
        ("xl/workbook.xml", workbook),
        ("xl/_rels/workbook.xml.rels", workbook_rels),
        ("xl/styles.xml", styles),
        ("xl/sharedStrings.xml", strings.xml()),
    ] + [(f"xl/worksheets/sheet{i + 1}.xml", xml) for i, xml in enumerate(sheet_xmls)]

    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as zf:
        for name, data in parts:
            info = zipfile.ZipInfo(name, date_time=ZIP_DATE)
            info.compress_type = zipfile.ZIP_DEFLATED
            zf.writestr(info, data)


# Every cell type, with duplicate, empty, numeric and reserved headers. Row 4 is empty, and
# row 5 has a cell beyond the last header.
CELL_TYPES = {
    1: {
        "A": s("Market"),
        "B": s("Year"),
        "C": s("Share"),
        "D": s("Active"),
        "E": s("Opened"),
        "F": s("Updated"),
        "G": s("Start Time"),
        "H": s("Code"),
        "I": s("Market"),
        # J has no header.
        "K": s("2GO M2D %"),
        "L": n(2026),
        "M": s("Status"),
        "N": s("Total"),
        "O": s("Label"),
        "P": s("Lookup"),
        "Q": s("Elapsed"),
        "R": s("Due"),
        "S": s("_meta"),
    },
    2: {
        "A": s("North"),
        "B": n(2026),
        "C": n(0.0542),
        "D": b(True),
        "E": n(45464, 1),
        "F": n(45464.6041666667, 2),
        "G": n(0.6041666667, 3),
        "H": s("00123"),
        "I": s("NA"),
        "J": s("no header"),
        "K": n(-12.5),
        "L": s("NULL"),
        "M": e("#N/A"),
        "N": f("SUM(B2:B3)", n(4051)),
        "O": f('IF(D2,"open","closed")', s("open")),
        "P": f("[1]Sheet1!A1", n(17)),
        "Q": n(1.5, 4),
        "R": n(46000, 5),
        "S": s("reserved"),
    },
    3: {
        "A": inline("South", " (rich)"),
        "B": n(2025),
        "C": n(1),
        "D": b(False),
        "E": n(-1, 1),
        "M": f("1/0", e("#DIV/0!")),
        "N": f("B3*2", n(4050)),
        "O": f("D3", b(False)),
    },
    5: {
        "A": s("East"),
        "H": s(""),
        "T": s("beyond headers"),
    },
}

BACKUP = {
    1: {"A": s("Market"), "B": s("Year")},
    2: {"A": s("North"), "B": n(2024)},
}

LOOKUP = {
    1: {"A": s("Key"), "B": s("Value")},
    2: {"A": s("a"), "B": n(1)},
}

# A report with title rows above the data, which starts at B3. Dates use the 1904 system.
REPORT_1904 = {
    1: {"A": s("Quarterly report")},
    2: {"A": s("Generated for testing")},
    3: {"A": s("ignored"), "B": s("Region"), "C": s("Day"), "D": s("Amount")},
    4: {"A": s("ignored"), "B": s("West"), "C": n(44002, 1), "D": n(10)},
    5: {"B": s("East"), "C": n(44003.25, 2), "D": n(20.5)},
}

# The built-in formats of STYLES, plus custom formats that need parsing:
#   6: custom 165, a date and time (yyyy-mm-dd hh:mm:ss)
#   7: custom 166, a time with a locale (h:mm:ss AM/PM)
#   8: built-in 30, an East Asian date whose format code isn't in the workbook
DATE_STYLES = (
    STYLES.replace('<numFmts count="1">', '<numFmts count="3">')
    .replace(
        "</numFmts>",
        '<numFmt numFmtId="165" formatCode="yyyy\\-mm\\-dd\\ hh:mm:ss"/>'
        '<numFmt numFmtId="166" formatCode="[$-F400]h:mm:ss\\ AM/PM"/></numFmts>',
    )
    .replace('<cellXfs count="6">', '<cellXfs count="9">')
    .replace(
        "</cellXfs>",
        "".join(
            f'<xf numFmtId="{id}" fontId="0" fillId="0" borderId="0" xfId="0" applyNumberFormat="1"/>\n'
            for id in (165, 166, 30)
        )
        + "</cellXfs>",
    )
)

# Each column has one date format, over values that look like another kind of date: a
# date-time at midnight, a date with a time of day, and a time of more than a day.
DATE_FORMATS = {
    1: {
        "A": s("DateTime"),
        "B": s("Custom DateTime"),
        "C": s("Date"),
        "D": s("Time"),
        "E": s("Custom Time"),
        "F": s("Unknown"),
    },
    2: {
        "A": n(45464.6041666667, 2),
        "B": n(45464.6041666667, 6),
        "C": n(45464, 1),
        "D": n(0.5, 3),
        "E": n(0.5, 7),
        "F": n(45464, 8),
    },
    3: {
        "A": n(45465, 2),
        "B": n(45465, 6),
        "C": n(45465.25, 1),
        "D": n(1.25, 3),
        "E": n(1.25, 7),
        "F": n(45465.25, 8),
    },
    4: {
        "A": n(0.5, 2),
        "B": n(0.5, 6),
        "C": n(0, 1),
        "D": n(0, 3),
        "E": n(0, 7),
    },
}

# styles.xml with a 2,048-character font name, which Excel caps at 31. calamine copies the
# font into every cell format, so long names times many formats exhaust memory. The parser
# must reject it before calamine opens the workbook.
LONG_FONT_NAME_STYLES = STYLES.replace(
    '<name val="Calibri"/>', f'<name val="{"A" * 2048}"/>'
)

# styles.xml padded to just over the parser's 64 MiB limit for parts that calamine reads
# whole. The padding compresses to about 64 KiB, and the parser must reject the part by its
# declared size without inflating it.
LARGE_STYLES = STYLES.replace(
    "<styleSheet", f"<!--{' ' * (64 * 1024 * 1024)}--><styleSheet", 1
)

if __name__ == "__main__":
    write_workbook(
        "valid-cell-types.xlsx",
        [
            ("Weekly Report [2026]", "visible", CELL_TYPES),
            ("Weekly_Backup", "visible", BACKUP),
            ("Lookup", "hidden", LOOKUP),
        ],
    )
    write_workbook("valid-1904-report.xlsx", [("Report", "visible", REPORT_1904)], date1904=True)
    write_workbook(
        "valid-date-formats.xlsx",
        [("Dates", "visible", DATE_FORMATS)],
        styles=DATE_STYLES,
    )
    write_workbook(
        "invalid-long-font-name.xlsx",
        [("Sheet1", "visible", BACKUP)],
        styles=LONG_FONT_NAME_STYLES,
    )
    write_workbook(
        "invalid-large-styles.xlsx",
        [("Sheet1", "visible", BACKUP)],
        styles=LARGE_STYLES,
    )

    # Workbooks wrapped in outer compression, which the parser removes before reading them.
    with open("valid-cell-types.xlsx", "rb") as f:
        workbook = f.read()
    with open("valid-cell-types.xlsx.gz", "wb") as f:
        f.write(gzip.compress(workbook, mtime=0))
    with zipfile.ZipFile("valid-workbooks.zip", "w", zipfile.ZIP_DEFLATED) as zf:
        for name in ["valid-cell-types.xlsx", "valid-1904-report.xlsx"]:
            with open(name, "rb") as f:
                zf.writestr(zipfile.ZipInfo(name, date_time=ZIP_DATE), f.read())
