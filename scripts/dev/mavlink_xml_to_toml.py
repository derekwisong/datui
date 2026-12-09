#!/usr/bin/env python3
"""Convert upstream MAVLink XML dialect files into datui definition TOML."""

from __future__ import annotations

import argparse
import json
import re
import sys
import tomllib
import xml.etree.ElementTree as ET
from dataclasses import dataclass, field
from pathlib import Path

I64_MIN = -(1 << 63)
I64_MAX = (1 << 63) - 1
MAX_PAYLOAD_BYTES = 255

# MAVLink XML base type -> (element wire bytes, datui type, CRC type name, is_integer)
TYPE_MAP: dict[str, tuple[int, str, str, bool]] = {
    "uint8_t": (1, "u1", "uint8_t", True),
    "uint8_t_mavlink_version": (1, "u1", "uint8_t", True),
    "int8_t": (1, "s1", "int8_t", True),
    "char": (1, "str", "char", False),
    "uint16_t": (2, "u2le", "uint16_t", True),
    "int16_t": (2, "s2le", "int16_t", True),
    "uint32_t": (4, "u4le", "uint32_t", True),
    "int32_t": (4, "s4le", "int32_t", True),
    "uint64_t": (8, "u8le", "uint64_t", True),
    "int64_t": (8, "s8le", "int64_t", True),
    "float": (4, "f4le", "float", False),
    "double": (8, "f8le", "double", False),
}

ARRAY_RE = re.compile(r"^([A-Za-z0-9_]+)(?:\[(\d+)\])?$")
SHIFT_RE = re.compile(r"^(\d+)\s*<<\s*(\d+)$")


@dataclass
class FieldDef:
    name: str
    xml_type: str
    base_type: str
    array_len: int
    element_size: int
    datui_type: str
    crc_type: str
    is_integer: bool
    is_extension: bool
    offset: int = 0
    unit: str | None = None
    enum_name: str | None = None


@dataclass
class MessageDef:
    id: int
    name: str
    base_length: int
    payload_length: int
    crc_extra: int
    fields: list[FieldDef] = field(default_factory=list)


@dataclass
class EnumDef:
    name: str
    bitmask: bool
    entries: dict[int, str] = field(default_factory=dict)


def _clean_text(text: str | None) -> str | None:
    if text is None:
        return None
    cleaned = "".join(ch for ch in text.strip() if ord(ch) >= 0x20 and ord(ch) != 0x7F)
    return cleaned or None


def _parse_int(raw: str) -> int:
    text = raw.strip()
    if m := SHIFT_RE.match(text):
        return int(m.group(1)) << int(m.group(2))
    return int(text, 0)


def crc16_mcrf4xx(data: bytes, init: int = 0xFFFF) -> int:
    crc = init
    for byte in data:
        tmp = byte ^ (crc & 0xFF)
        tmp ^= (tmp << 4) & 0xFF
        crc = ((crc >> 8) ^ (tmp << 8) ^ (tmp << 3) ^ (tmp >> 4)) & 0xFFFF
    return crc


def compute_crc_extra(message_name: str, base_fields: list[FieldDef]) -> int:
    buf = bytearray()
    buf.extend(f"{message_name} ".encode("ascii"))
    for f in base_fields:
        buf.extend(f"{f.crc_type} {f.name} ".encode("ascii"))
        if f.array_len > 0:
            buf.append(f.array_len & 0xFF)
    crc = crc16_mcrf4xx(bytes(buf))
    return ((crc & 0xFF) ^ (crc >> 8)) & 0xFF


def _parse_field_type(raw: str) -> tuple[str, int, int, str, str, bool]:
    m = ARRAY_RE.match(raw.strip())
    if not m:
        raise ValueError(f"unsupported MAVLink field type: {raw!r}")
    base_type = m.group(1)
    array_len = int(m.group(2)) if m.group(2) is not None else 0
    if m.group(2) is not None and array_len <= 0:
        raise ValueError(f"array length must be positive: {raw!r}")
    if base_type not in TYPE_MAP:
        raise ValueError(f"unknown MAVLink base type: {base_type!r}")
    elem_size, datui_type, crc_type, is_int = TYPE_MAP[base_type]
    return base_type, array_len, elem_size, datui_type, crc_type, is_int


def _parse_message(elem: ET.Element) -> MessageDef:
    msg_id = _parse_int(elem.attrib["id"])
    msg_name = _clean_text(elem.attrib["name"])
    if not msg_name:
        raise ValueError(f"message {msg_id} has empty name")

    base_fields: list[FieldDef] = []
    ext_fields: list[FieldDef] = []
    in_extensions = False
    for child in elem:
        if child.tag == "extensions":
            in_extensions = True
            continue
        if child.tag != "field":
            continue
        fname = _clean_text(child.attrib["name"])
        if not fname:
            raise ValueError(f"message {msg_name} has field with empty name")
        xml_type = child.attrib["type"]
        base_type, array_len, elem_size, datui_type, crc_type, is_int = _parse_field_type(xml_type)
        fdef = FieldDef(
            name=fname,
            xml_type=xml_type,
            base_type=base_type,
            array_len=array_len,
            element_size=elem_size,
            datui_type=datui_type,
            crc_type=crc_type,
            is_integer=is_int,
            is_extension=in_extensions,
            unit=_clean_text(child.attrib.get("units")),
            enum_name=_clean_text(child.attrib.get("enum")),
        )
        if in_extensions:
            ext_fields.append(fdef)
        else:
            base_fields.append(fdef)

    # MAVLink wire ordering: base fields are stable-sorted by descending element size;
    # extension fields keep their XML declaration order after base_length.
    base_fields.sort(key=lambda f: f.element_size, reverse=True)

    offset = 0
    for f in base_fields:
        f.offset = offset
        offset += f.element_size * (f.array_len if f.array_len > 0 else 1)
    base_length = offset

    for f in ext_fields:
        f.offset = offset
        offset += f.element_size * (f.array_len if f.array_len > 0 else 1)
    payload_length = offset

    if payload_length > MAX_PAYLOAD_BYTES:
        raise ValueError(
            f"message {msg_name} (id {msg_id}) payload_length {payload_length} exceeds {MAX_PAYLOAD_BYTES}"
        )

    crc_extra = compute_crc_extra(msg_name, base_fields)
    return MessageDef(
        id=msg_id,
        name=msg_name,
        base_length=base_length,
        payload_length=payload_length,
        crc_extra=crc_extra,
        fields=[*base_fields, *ext_fields],
    )


def _resolve_include(root_dir: Path, current_dir: Path, inc_text: str) -> Path:
    inc_path = (current_dir / inc_text.strip()).resolve()
    root_resolved = root_dir.resolve()
    try:
        inc_path.relative_to(root_resolved)
    except ValueError as exc:
        raise ValueError(f"include path escapes XML root directory: {inc_text!r}") from exc
    return inc_path


def load_dialect(
    xml_path: Path,
    *,
    root_dir: Path | None = None,
) -> tuple[dict[int, MessageDef], dict[str, EnumDef]]:
    root = (root_dir or xml_path.parent).resolve()
    visited: set[Path] = set()
    messages: dict[int, MessageDef] = {}
    enums: dict[str, EnumDef] = {}

    def walk(path: Path) -> None:
        resolved = path.resolve()
        if resolved in visited:
            return
        visited.add(resolved)

        tree = ET.parse(resolved)
        doc = tree.getroot()

        for inc in doc.findall("include"):
            if inc.text and inc.text.strip():
                walk(_resolve_include(root, resolved.parent, inc.text))

        enums_elem = doc.find("enums")
        if enums_elem is not None:
            for enum_elem in enums_elem.findall("enum"):
                ename = _clean_text(enum_elem.attrib.get("name"))
                if not ename:
                    continue
                is_bitmask = enum_elem.attrib.get("bitmask", "").lower() == "true"
                existing = enums.get(ename)
                if existing is None:
                    existing = EnumDef(name=ename, bitmask=is_bitmask)
                    enums[ename] = existing
                elif is_bitmask:
                    existing.bitmask = True
                next_val = 0
                for entry in enum_elem.findall("entry"):
                    label = _clean_text(entry.attrib.get("name"))
                    if not label:
                        continue
                    if "value" in entry.attrib:
                        val = _parse_int(entry.attrib["value"])
                    else:
                        val = next_val
                    next_val = val + 1
                    if I64_MIN <= val <= I64_MAX:
                        existing.entries[val] = label

        msgs_elem = doc.find("messages")
        if msgs_elem is not None:
            for msg_elem in msgs_elem.findall("message"):
                msg = _parse_message(msg_elem)
                messages[msg.id] = msg

    walk(xml_path)
    return messages, enums


def _toml_str(value: str) -> str:
    return json.dumps(value, ensure_ascii=False)


def render_toml(
    dialect_name: str,
    messages: dict[int, MessageDef],
    enums: dict[str, EnumDef],
) -> str:
    lines: list[str] = [
        "# Generated by scripts/dev/mavlink_xml_to_toml.py; do not edit by hand.",
        f"name = {_toml_str(dialect_name)}",
        "",
    ]

    for msg_id in sorted(messages):
        msg = messages[msg_id]
        lines.append("[[messages]]")
        lines.append(f"id = {msg.id}")
        lines.append(f"name = {_toml_str(msg.name)}")
        lines.append(f"base_length = {msg.base_length}")
        lines.append(f"payload_length = {msg.payload_length}")
        lines.append(f"values = {{ crc_extra = {msg.crc_extra} }}")
        if not msg.fields:
            lines.append("fields = []")
        else:
            lines.append("fields = [")
            for f in msg.fields:
                parts = [
                    f"name = {_toml_str(f.name)}",
                    f"type = {_toml_str(f.datui_type)}",
                    f"offset = {f.offset}",
                ]
                if f.datui_type == "str":
                    count = f.array_len if f.array_len > 0 else 1
                    parts.append(f"count = {count}")
                elif f.array_len > 0:
                    parts.append(f"count = {f.array_len}")
                if f.unit:
                    parts.append(f"unit = {_toml_str(f.unit)}")
                if f.is_integer and f.enum_name:
                    enum_def = enums.get(f.enum_name)
                    if enum_def and not enum_def.bitmask and enum_def.entries:
                        enum_items = ", ".join(
                            f"{_toml_str(str(k))} = {_toml_str(v)}"
                            for k, v in sorted(enum_def.entries.items())
                        )
                        parts.append(f"enum = {{ {enum_items} }}")
                lines.append("    { " + ", ".join(parts) + " },")
            lines.append("]")
        lines.append("")

    rendered = "\n".join(lines)
    # Round-trip validate with stdlib tomllib before returning.
    tomllib.loads(rendered)
    return rendered


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Convert a MAVLink XML dialect to a datui definition TOML file."
    )
    parser.add_argument("xml", type=Path, help="Path to the MAVLink XML dialect file")
    parser.add_argument("-o", "--output", type=Path, required=True, help="Output TOML path")
    parser.add_argument(
        "--name",
        help="Definition file name (defaults to the XML file stem)",
    )
    parser.add_argument(
        "--xml-root",
        type=Path,
        help="Root directory bounding <include> resolution (defaults to XML parent)",
    )
    args = parser.parse_args(argv)

    dialect_name = args.name or args.xml.stem
    messages, enums = load_dialect(args.xml, root_dir=args.xml_root)
    toml_text = render_toml(dialect_name, messages, enums)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(toml_text, encoding="utf-8")
    return 0


if __name__ == "__main__":
    sys.exit(main())
