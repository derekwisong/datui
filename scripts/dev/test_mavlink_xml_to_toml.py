#!/usr/bin/env python3
"""Unit tests for scripts/dev/mavlink_xml_to_toml.py."""

from __future__ import annotations

import tempfile
import tomllib
import unittest
from pathlib import Path

from scripts.dev import mavlink_xml_to_toml as conv


class MavlinkXmlToTomlTests(unittest.TestCase):
    def test_known_crc_extra_and_wire_ordering(self) -> None:
        xml = """\
<mavlink>
  <enums>
    <enum name="MAV_TYPE">
      <entry value="0" name="MAV_TYPE_GENERIC"/>
      <entry value="2" name="MAV_TYPE_QUADROTOR"/>
    </enum>
    <enum name="MAV_MODE_FLAG" bitmask="true">
      <entry value="128" name="MAV_MODE_FLAG_SAFETY_ARMED"/>
    </enum>
  </enums>
  <messages>
    <message id="0" name="HEARTBEAT">
      <field type="uint8_t" name="type" enum="MAV_TYPE"/>
      <field type="uint8_t" name="autopilot"/>
      <field type="uint8_t" name="base_mode" enum="MAV_MODE_FLAG"/>
      <field type="uint32_t" name="custom_mode"/>
      <field type="uint8_t" name="system_status"/>
      <field type="uint8_t_mavlink_version" name="mavlink_version"/>
    </message>
    <message id="30" name="ATTITUDE">
      <field type="uint32_t" name="time_boot_ms" units="ms"/>
      <field type="float" name="roll" units="rad"/>
      <field type="float" name="pitch" units="rad"/>
      <field type="float" name="yaw" units="rad"/>
      <field type="float" name="rollspeed" units="rad/s"/>
      <field type="float" name="pitchspeed" units="rad/s"/>
      <field type="float" name="yawspeed" units="rad/s"/>
    </message>
    <message id="253" name="STATUSTEXT">
      <field type="uint8_t" name="severity"/>
      <field type="char[50]" name="text"/>
      <extensions/>
      <field type="uint16_t" name="id"/>
      <field type="uint8_t" name="chunk_seq"/>
    </message>
  </messages>
</mavlink>
"""
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "common.xml"
            path.write_text(xml, encoding="utf-8")
            messages, enums = conv.load_dialect(path)
            rendered = conv.render_toml("common", messages, enums)

        parsed = tomllib.loads(rendered)
        self.assertEqual(parsed["name"], "common")
        by_id = {m["id"]: m for m in parsed["messages"]}

        # Official MAVLink CRC_EXTRA constants: HEARTBEAT=50, ATTITUDE=39, STATUSTEXT=83.
        hb = by_id[0]
        self.assertEqual(hb["values"]["crc_extra"], 50)
        self.assertEqual(hb["base_length"], 9)
        self.assertEqual(hb["payload_length"], 9)
        # custom_mode (uint32_t) must be sorted first at offset 0.
        self.assertEqual(hb["fields"][0]["name"], "custom_mode")
        self.assertEqual(hb["fields"][0]["offset"], 0)
        self.assertEqual(hb["fields"][0]["type"], "u4le")
        # Non-bitmask enum attached; bitmask enum omitted.
        type_field = next(f for f in hb["fields"] if f["name"] == "type")
        self.assertEqual(type_field["enum"], {"0": "MAV_TYPE_GENERIC", "2": "MAV_TYPE_QUADROTOR"})
        mode_field = next(f for f in hb["fields"] if f["name"] == "base_mode")
        self.assertNotIn("enum", mode_field)

        att = by_id[30]
        self.assertEqual(att["values"]["crc_extra"], 39)
        self.assertEqual(att["base_length"], 28)

        st = by_id[253]
        self.assertEqual(st["values"]["crc_extra"], 83)
        self.assertEqual(st["base_length"], 51)
        self.assertEqual(st["payload_length"], 54)
        text_field = next(f for f in st["fields"] if f["name"] == "text")
        self.assertEqual(text_field["type"], "str")
        self.assertEqual(text_field["count"], 50)
        self.assertEqual(text_field["offset"], 1)
        # Extension fields keep XML order after base_length.
        ext_id = next(f for f in st["fields"] if f["name"] == "id")
        ext_seq = next(f for f in st["fields"] if f["name"] == "chunk_seq")
        self.assertEqual(ext_id["offset"], 51)
        self.assertEqual(ext_seq["offset"], 53)

    def test_includes_and_scalar_char_and_path_escape(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "base.xml").write_text(
                """\
<mavlink>
  <messages>
    <message id="1" name="BASE_MSG">
      <field type="char" name="flag"/>
      <field type="int16_t" name="delta"/>
    </message>
  </messages>
</mavlink>
""",
                encoding="utf-8",
            )
            child = root / "child.xml"
            child.write_text(
                """\
<mavlink>
  <include>base.xml</include>
  <messages>
    <message id="2" name="CHILD_MSG">
      <field type="float[3]" name="vec"/>
    </message>
  </messages>
</mavlink>
""",
                encoding="utf-8",
            )
            messages, enums = conv.load_dialect(child)
            parsed = tomllib.loads(conv.render_toml("child", messages, enums))
            by_id = {m["id"]: m for m in parsed["messages"]}
            self.assertIn(1, by_id)
            self.assertIn(2, by_id)
            flag_field = next(f for f in by_id[1]["fields"] if f["name"] == "flag")
            self.assertEqual(flag_field["type"], "str")
            self.assertEqual(flag_field["count"], 1)
            vec_field = by_id[2]["fields"][0]
            self.assertEqual(vec_field["type"], "f4le")
            self.assertEqual(vec_field["count"], 3)

            # Reject <include> escaping root_dir.
            sub = root / "sub"
            sub.mkdir()
            evil = sub / "evil.xml"
            evil.write_text("<mavlink><include>../base.xml</include></mavlink>", encoding="utf-8")
            with self.assertRaises(ValueError):
                conv.load_dialect(evil, root_dir=sub)


if __name__ == "__main__":
    unittest.main()
