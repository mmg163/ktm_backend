#!/usr/bin/env python3
"""Extract the Directory import sheets as UTF-8 semicolon-delimited CSV."""

import argparse
import csv
from pathlib import Path
import posixpath
import re
from xml.etree import ElementTree
from zipfile import ZipFile


SHEET_NS = {"m": "http://schemas.openxmlformats.org/spreadsheetml/2006/main"}
REL_ID = "{http://schemas.openxmlformats.org/officeDocument/2006/relationships}id"


def concatenate_text(element):
    return "".join(node.text or "" for node in element.findall(".//m:t", SHEET_NS))


def read_xml(archive, name):
    return ElementTree.fromstring(archive.read(name))


def shared_strings(archive):
    if "xl/sharedStrings.xml" not in archive.namelist():
        return []
    return [concatenate_text(item) for item in read_xml(archive, "xl/sharedStrings.xml")]


def zero_widths(archive):
    if "xl/styles.xml" not in archive.namelist():
        return []
    styles = read_xml(archive, "xl/styles.xml")
    formats = {
        item.get("numFmtId"): item.get("formatCode", "")
        for item in styles.findall("m:numFmts/m:numFmt", SHEET_NS)
    }
    masks = [formats.get(item.get("numFmtId"), "") for item in styles.findall("m:cellXfs/m:xf", SHEET_NS)]
    return [len(mask) if re.fullmatch("0+", mask) else 0 for mask in masks]


def sheet_paths(archive):
    relationships = {
        item.get("Id"): item.get("Target")
        for item in read_xml(archive, "xl/_rels/workbook.xml.rels").findall("*")
    }
    sheets = read_xml(archive, "xl/workbook.xml").findall("m:sheets/m:sheet", SHEET_NS)
    for sheet in sheets:
        target = relationships[sheet.get(REL_ID)]
        path = target[1:] if target.startswith("/") else posixpath.normpath(posixpath.join("xl", target))
        yield sheet.get("name"), path


def cell_value(cell, strings, widths):
    kind = cell.get("t")
    if kind == "inlineStr":
        return concatenate_text(cell)
    value = cell.findtext("m:v", "", SHEET_NS)
    if kind == "s" and value:
        return strings[int(value)]
    style = int(cell.get("s", "0"))
    if kind in (None, "n") and style < len(widths) and value.isdigit():
        return value.zfill(widths[style])
    return value


def column_index(reference):
    index = 0
    for letter in re.match(r"[A-Z]+", reference).group():
        index = index * 26 + ord(letter) - ord("A") + 1
    return index - 1


def sheet_rows(path, wanted):
    with ZipFile(path) as archive:
        sheets = dict(sheet_paths(archive))
        if wanted not in sheets:
            raise ValueError(f"{path.name}: required sheet {wanted!r} is missing")
        strings, widths = shared_strings(archive), zero_widths(archive)
        document = read_xml(archive, sheets[wanted])
        for row in document.findall("m:sheetData/m:row", SHEET_NS):
            columns = {}
            for cell in row.findall("m:c", SHEET_NS):
                value = cell_value(cell, strings, widths)
                if value:
                    columns[column_index(cell.get("r"))] = value
            if columns:
                yield [columns.get(index, "") for index in range(max(columns) + 1)]


def write_csv(path, rows):
    with path.open("w", encoding="utf-8", newline="") as output:
        csv.writer(output, delimiter=";").writerows(rows)


def pilot_rows(workbook):
    yield ["Сотрудник", "Камера", "Клиент", "skud_person_id", "schedule"]
    for row in sheet_rows(workbook, "Sheet1"):
        row.extend([""] * (7 - len(row)))
        if row[0].strip().isdigit() and row[1].strip():
            yield [row[1], row[5], row[6], "", ""]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mapping", type=Path, required=True, help="Workbook with Справочник КТМ and Справочник СКУД")
    parser.add_argument("--employees", type=Path, help="Separate workbook with Сотрудники, defaults to --mapping")
    parser.add_argument("--pilot", type=Path, help="Optional pilot workbook")
    parser.add_argument("--output", type=Path, required=True, help="Output folder for UTF-8 CSV")
    arguments = parser.parse_args()
    outputs = {
        "departments.csv": list(sheet_rows(arguments.mapping, "Справочник КТМ")),
        "skud_links.csv": list(sheet_rows(arguments.mapping, "Справочник СКУД")),
        "employees.csv": list(sheet_rows(arguments.employees or arguments.mapping, "Сотрудники")),
    }
    if arguments.pilot is not None:
        outputs["pilot.csv"] = list(pilot_rows(arguments.pilot))
    arguments.output.mkdir(parents=True, exist_ok=True)
    for name, rows in outputs.items():
        write_csv(arguments.output / name, rows)


if __name__ == "__main__":
    main()
