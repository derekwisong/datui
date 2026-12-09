//! Flight logs: PX4 ULog and ArduPilot DataFlash, a table per topic or message type,
//! listed on the home screen like a directory and opened without reading the log
//! again.
//!
//! Fixtures are written by `scripts/generate_sample_data.py` under
//! `tests/sample-data/flight/`. Anything a test writes goes to `fixture_dir()`.

use crate::common::{self, drain_events, pump_open_until_loaded};
use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use datui::home::Row;
use datui::{App, AppEvent, InputMode, OpenOptions};
use polars::prelude::*;
use std::path::PathBuf;
use std::sync::mpsc;

fn flight() -> PathBuf {
    common::ensure_sample_data();
    PathBuf::from("tests/sample-data/flight")
}

fn open_with(path: PathBuf, options: OpenOptions) -> (App, mpsc::Receiver<AppEvent>) {
    let (tx, rx) = mpsc::channel();
    let mut app = App::new(tx, common::test_runtime());
    pump_open_until_loaded(&mut app, &rx, vec![path], options);
    (app, rx)
}

fn table(name: &str) -> OpenOptions {
    OpenOptions {
        table: Some(name.to_string()),
        ..OpenOptions::default()
    }
}

fn frame(app: &App) -> DataFrame {
    app.data_table_state
        .as_ref()
        .expect("a dataset is open")
        .lf()
        .clone()
        .collect()
        .expect("collect")
}

fn names(df: &DataFrame) -> Vec<String> {
    df.get_column_names()
        .iter()
        .map(|n| n.to_string())
        .collect()
}

fn listed(app: &App) -> Vec<String> {
    app.home
        .visible()
        .iter()
        .filter_map(|r| match r {
            Row::Entry { entry, .. } => Some(entry.name.clone()),
            _ => None,
        })
        .collect()
}

fn key(app: &mut App, rx: &mpsc::Receiver<AppEvent>, code: KeyCode) {
    let mut next = app.event(AppEvent::Key(KeyEvent::new(code, KeyModifiers::NONE)));
    while let Some(event) = next {
        next = app.event(event);
    }
    drain_events(app, rx);
}

/// Handle events until the home screen lists the log's tables.
fn settle_home(app: &mut App, rx: &mpsc::Receiver<AppEvent>) {
    let listed = common::handle_until(app, rx, std::time::Duration::from_secs(30), |app| {
        !app.home.listing_in_flight
            && (app.home.sections.iter()).any(|s| s.rows.iter().any(|r| r.table.is_some()))
    });
    assert!(listed, "the listing never came");
    let area = ratatui::layout::Rect::new(0, 0, 100, 30);
    let mut buf = ratatui::buffer::Buffer::empty(area);
    ratatui::widgets::Widget::render(&mut *app, area, &mut buf);
}

/// A ULog file lands on the home screen inside it, a row per topic and instance and
/// the text and parameter tables; Enter opens one, q comes back to the list.
#[test]
fn a_ulog_lands_on_its_topics() {
    let ulg = flight().join("flight.ulg");
    let (mut app, rx) = open_with(ulg.clone(), OpenOptions::default());
    settle_home(&mut app, &rx);
    assert_eq!(app.error_message(), None);
    assert_eq!(app.input_mode, InputMode::Home);
    assert_eq!(app.home.browsing.as_deref(), Some(ulg.as_path()));
    assert_eq!(
        listed(&app),
        [
            "sensor_accel.0",
            "sensor_accel.1",
            "vehicle_status",
            "logged_messages",
            "parameters"
        ]
    );
    let at = app
        .home
        .visible()
        .iter()
        .position(|r| matches!(r, Row::Entry { entry, .. } if entry.name == "sensor_accel.1"))
        .unwrap();
    app.home.select(at);
    key(&mut app, &rx, KeyCode::Enter);
    assert_eq!(app.error_message(), None);
    assert!(app.at_table(), "{:?}", app.home.status);
    let df = frame(&app);
    assert_eq!(df.height(), 50);
    assert_eq!(
        names(&df),
        [
            "timestamp",
            "device_id",
            "accel.x",
            "accel.y",
            "accel.z",
            "temperature",
            "raw"
        ]
    );
    assert_eq!(
        df.column("device_id").unwrap().u32().unwrap().get(0),
        Some(102)
    );
    key(&mut app, &rx, KeyCode::Char('q'));
    settle_home(&mut app, &rx);
    assert_eq!(app.home.browsing.as_deref(), Some(ulg.as_path()));
}

#[test]
fn a_ulog_topic_by_table() {
    let (app, _rx) = open_with(flight().join("flight.ulg"), table("sensor_accel.0"));
    assert_eq!(app.error_message(), None);
    let df = frame(&app);
    // 100 written, one cut off by the end of the file.
    assert_eq!(df.height(), 100);
    assert_eq!(
        df.column("timestamp").unwrap().dtype(),
        &DataType::Duration(TimeUnit::Microseconds)
    );
    assert_eq!(
        df.column("raw").unwrap().dtype(),
        &DataType::Array(Box::new(DataType::Int16), 3)
    );
    let x = df.column("accel.x").unwrap().f32().unwrap();
    assert_eq!(x.get(99), Some(49.5));
    let state = app.data_table_state.as_ref().unwrap();
    let detail = state.format_detail().expect("the ULog tab");
    assert_eq!(detail.tab, "ULog");
    assert!(
        detail.list.iter().any(|(k, _)| k == "sys_name"),
        "{:?}",
        detail.list
    );
    let notes: Vec<String> = state.notes().iter().map(|n| n.summary.clone()).collect();
    assert!(notes.iter().any(|n| n.contains("skipped")), "{notes:?}");
    assert!(notes.iter().any(|n| n.contains("cut short")), "{notes:?}");

    let (app, _rx) = open_with(flight().join("flight.ulg"), table("vehicle_status"));
    let df = frame(&app);
    assert_eq!(df.height(), 10);
    let mode = df.column("mode").unwrap().str().unwrap();
    assert_eq!(mode.get(0), Some("MANUAL"));
    assert_eq!(mode.get(9), Some("MISSION"));

    let (app, _rx) = open_with(flight().join("flight.ulg"), table("logged_messages"));
    let df = frame(&app);
    assert_eq!(df.height(), 2);
    let text = df.column("message").unwrap().str().unwrap();
    assert_eq!(text.get(1), Some("Low battery"));
    assert_eq!(
        df.column("level").unwrap().str().unwrap().get(1),
        Some("warning")
    );

    let (app, _rx) = open_with(flight().join("flight.ulg"), table("parameters"));
    let df = frame(&app);
    assert_eq!(df.height(), 3, "two at the start and one change in flight");
}

#[test]
fn a_dataflash_log_by_its_first_bytes() {
    let bin = flight().join("00000042.BIN");
    let (mut app, rx) = open_with(bin.clone(), OpenOptions::default());
    settle_home(&mut app, &rx);
    assert_eq!(app.error_message(), None);
    assert_eq!(
        listed(&app),
        ["ATT", "FMTU", "GPS", "MSG", "MULT", "PARM", "UNIT"]
    );

    let (app, _rx) = open_with(bin.join("GPS"), OpenOptions::default());
    assert_eq!(app.error_message(), None);
    let df = frame(&app);
    assert_eq!(df.height(), 50);
    assert_eq!(names(&df), ["TimeUS", "Status", "Lat", "Lng", "Alt", "Ms"]);
    let lat = df.column("Lat").unwrap().f64().unwrap().get(0).unwrap();
    assert!((lat - 47.3977418).abs() < 1e-9, "{lat}");
    assert_eq!(df.column("Alt").unwrap().f64().unwrap().get(0), Some(488.5));
    let state = app.data_table_state.as_ref().unwrap();
    assert_eq!(state.unit_of("Lat"), Some("deglatitude"));
    assert_eq!(state.unit_of("Alt"), Some("m"));
    assert_eq!(state.format_detail().map(|d| d.tab), Some("DataFlash"));

    let (app, _rx) = open_with(bin, table("ATT"));
    let df = frame(&app);
    assert_eq!(df.height(), 200, "the record cut off at the end is not one");
    let roll = df.column("Roll").unwrap().f64().unwrap();
    assert_eq!(roll.get(0), Some(1.5));
    let state = app.data_table_state.as_ref().unwrap();
    let notes: Vec<String> = state.notes().iter().map(|n| n.summary.clone()).collect();
    assert!(notes.iter().any(|n| n.contains("skipped")), "{notes:?}");
}

/// The list comes from the pass the open made: a table chosen from it reads the same
/// index, and the home screen counts the tables once the log has been opened.
#[test]
fn the_home_screen_lists_an_opened_log() {
    let ulg = flight().join("flight.ulg");
    let (app, _rx) = open_with(ulg.clone(), table("vehicle_status"));
    assert_eq!(app.error_message(), None);
    let mut entry = datui::home::discover::Entry::for_test(&ulg, "flight.ulg");
    datui::home::discover::enrich(&mut entry);
    assert_eq!(entry.cost.tables, Some(5));
    let row = datui::home::discover::table_row(&ulg.join("sensor_accel.0")).unwrap();
    assert_eq!(row.columns.first().map(String::as_str), Some("timestamp"));
}

#[test]
fn mavlink_tlog_opens_timeline_recovers_and_switches_to_typed_tables() {
    let tlog = PathBuf::from("tests/fixtures/mavlink/sample.tlog");
    let (app, _rx) = open_with(tlog.clone(), OpenOptions::default());
    assert_eq!(app.error_message(), None);

    let state = app.data_table_state.as_ref().unwrap();
    assert!(state.is_at_defaults());
    assert_eq!(
        state.headers(),
        [
            "log_time",
            "sys",
            "comp",
            "seq",
            "msg_id",
            "message",
            "checksum_ok",
            "signature_present",
        ]
    );

    let notes: Vec<String> = state.notes().iter().map(|n| n.summary.clone()).collect();
    for expected in [
        "unsupported bits",
        "24 skipped bytes",
        "failed checksums",
        "unknown definitions",
        "truncated records",
    ] {
        assert!(
            notes.iter().any(|n| n.contains(expected)),
            "expected {expected:?} in {notes:?}"
        );
    }

    let timeline = state.format_read().unwrap().records.collect(6).unwrap();
    assert_eq!(timeline.height(), 6);
    let msgs: Vec<_> = (0..6)
        .map(|i| timeline.column("message").unwrap().str().unwrap().get(i))
        .collect();
    assert_eq!(
        msgs,
        [
            Some("HEARTBEAT"),
            Some("HEARTBEAT"),
            Some("ATTITUDE"),
            Some("STATUSTEXT"),
            Some("HEARTBEAT"),
            None,
        ]
    );
    let crc_ok: Vec<_> = (0..6)
        .map(|i| {
            timeline
                .column("checksum_ok")
                .unwrap()
                .bool()
                .unwrap()
                .get(i)
        })
        .collect();
    assert_eq!(
        crc_ok,
        [
            Some(true),
            Some(true),
            Some(true),
            Some(true),
            Some(false),
            None,
        ]
    );
    let signed: Vec<_> = (0..6)
        .map(|i| {
            timeline
                .column("signature_present")
                .unwrap()
                .bool()
                .unwrap()
                .get(i)
        })
        .collect();
    assert_eq!(
        signed,
        [
            Some(false),
            Some(false),
            Some(true),
            Some(false),
            Some(false),
            Some(false),
        ]
    );
    // Raw payload retains all transmitted bytes, including extra extension bytes.
    assert_eq!(
        timeline
            .column("payload")
            .unwrap()
            .binary()
            .unwrap()
            .get(3)
            .unwrap()
            .len(),
        56
    );
    assert_eq!(
        state.format_read().unwrap().records.definition_tables(),
        ["Messages", "HEARTBEAT", "ATTITUDE", "STATUSTEXT"]
    );

    // Typed HEARTBEAT table: excludes the bad-CRC row; zero-pads v2 trailing bytes.
    let (hb_app, _rx) = open_with(tlog.clone(), table("HEARTBEAT"));
    assert_eq!(hb_app.error_message(), None);
    let hb = frame(&hb_app);
    assert_eq!(hb.height(), 2);
    assert_eq!(hb.column("sys").unwrap().u8().unwrap().get(0), Some(1));
    assert_eq!(hb.column("sys").unwrap().u8().unwrap().get(1), Some(2));
    assert_eq!(
        hb.column("custom_mode").unwrap().u32().unwrap().get(1),
        Some(7)
    );
    assert_eq!(
        hb.column("type").unwrap().str().unwrap().get(0),
        Some("MAV_TYPE_QUADROTOR")
    );
    assert_eq!(
        hb.column("type").unwrap().str().unwrap().get(1),
        Some("MAV_TYPE_FIXED_WING")
    );
    assert_eq!(
        hb.column("mavlink_version").unwrap().u8().unwrap().get(1),
        Some(0)
    );
    assert_eq!(
        hb.column("system_status").unwrap().str().unwrap().get(1),
        Some("MAV_STATE_UNINIT")
    );

    // Typed ATTITUDE table (signed frame + zero-padded rates).
    let (att_app, _rx) = open_with(tlog.clone(), table("ATTITUDE"));
    assert_eq!(att_app.error_message(), None);
    let att = frame(&att_app);
    assert_eq!(att.height(), 1);
    assert_eq!(att.column("roll").unwrap().f32().unwrap().get(0), Some(0.5));
    assert_eq!(
        att.column("pitch").unwrap().f32().unwrap().get(0),
        Some(-0.25)
    );
    assert_eq!(
        att.column("rollspeed").unwrap().f32().unwrap().get(0),
        Some(0.0)
    );

    // Typed STATUSTEXT table (UTF-8 trimmed string + extension fields).
    let (st_app, _rx) = open_with(tlog, table("STATUSTEXT"));
    assert_eq!(st_app.error_message(), None);
    let st = frame(&st_app);
    assert_eq!(st.height(), 1);
    assert_eq!(st.column("text").unwrap().str().unwrap().get(0), Some("OK"));
    assert_eq!(st.column("id").unwrap().u16().unwrap().get(0), Some(42));
    assert_eq!(
        st.column("chunk_seq").unwrap().u8().unwrap().get(0),
        Some(1)
    );
}

#[test]
fn mavlink_tlog_detection_explicit_open_and_dialect_selection() {
    use datui::config::{AppConfig, DefinitionSetConfig};
    use datui::formats::Registry;

    let dir = tempfile::tempdir().unwrap();
    let registry = Registry::load(&[]);

    // Unrelated file with .tlog extension must not match mavlink.tlog.
    let junk = dir.path().join("unrelated.tlog");
    let junk_bytes = b"not a mavlink telemetry log at all\n";
    std::fs::write(&junk, junk_bytes).unwrap();
    assert!(
        registry
            .matching(&junk, false, |_| Some(junk_bytes.to_vec()))
            .is_none()
    );

    // Unknown-ID-only .tlog fails auto-detect, but opens via explicit --format mavlink.tlog.
    let unknown_only = dir.path().join("unknown_only.tlog");
    let sample_bytes = std::fs::read("tests/fixtures/mavlink/sample.tlog").unwrap();
    // Slice out just row 5 (the unknown ID 99999 packet at bytes 225..248).
    std::fs::write(&unknown_only, &sample_bytes[225..248]).unwrap();
    assert!(
        registry
            .matching(&unknown_only, false, |_| {
                Some(sample_bytes[225..248].to_vec())
            })
            .is_none()
    );
    let (explicit_app, _rx) = open_with(
        unknown_only,
        OpenOptions {
            spec_name: Some("mavlink.tlog".to_owned()),
            ..OpenOptions::default()
        },
    );
    assert_eq!(explicit_app.error_message(), None);
    let df = frame(&explicit_app);
    assert_eq!(df.height(), 1);
    assert_eq!(
        df.column("msg_id").unwrap().u64().unwrap().get(0),
        Some(99999)
    );
    assert_eq!(df.column("message").unwrap().str().unwrap().get(0), None);
    assert_eq!(
        df.column("checksum_ok").unwrap().bool().unwrap().get(0),
        None
    );

    // Reopen sample.tlog with custom_dialect.toml selected for the `mavlink` set.
    let tlog = PathBuf::from("tests/fixtures/mavlink/sample.tlog");
    let mut config = AppConfig::default();
    config.definition_sets.insert(
        "mavlink".into(),
        DefinitionSetConfig {
            dialect_files: vec![PathBuf::from("tests/fixtures/mavlink/custom_dialect.toml")],
        },
    );
    config
        .selected_definitions
        .insert("mavlink".into(), "custom_dialect".into());

    let (tx, rx) = mpsc::channel();
    let mut app = App::new_with_config(
        tx,
        common::test_runtime(),
        datui::Theme::from_config(&datui::config::ThemeConfig::default()).unwrap(),
        config,
    );
    pump_open_until_loaded(&mut app, &rx, vec![tlog.clone()], OpenOptions::default());
    assert_eq!(app.error_message(), None);
    let state = app.data_table_state.as_ref().unwrap();
    let notes: Vec<String> = state.notes().iter().map(|n| n.summary.clone()).collect();
    assert!(
        !notes.iter().any(|n| n.contains("unknown definitions")),
        "{notes:?}"
    );
    assert!(
        state
            .format_read()
            .unwrap()
            .records
            .definition_tables()
            .contains(&"BENCH_TELEM".to_owned())
    );
    let timeline = state.format_read().unwrap().records.collect(6).unwrap();
    assert_eq!(
        timeline.column("message").unwrap().str().unwrap().get(5),
        Some("BENCH_TELEM")
    );
    assert_eq!(
        timeline
            .column("checksum_ok")
            .unwrap()
            .bool()
            .unwrap()
            .get(5),
        Some(true)
    );

    // Open the typed BENCH_TELEM table under the same config.
    let (tx, rx) = mpsc::channel();
    let mut typed_config = AppConfig::default();
    typed_config.definition_sets.insert(
        "mavlink".into(),
        DefinitionSetConfig {
            dialect_files: vec![PathBuf::from("tests/fixtures/mavlink/custom_dialect.toml")],
        },
    );
    typed_config
        .selected_definitions
        .insert("mavlink".into(), "custom_dialect".into());
    let mut typed_app = App::new_with_config(
        tx,
        common::test_runtime(),
        datui::Theme::from_config(&datui::config::ThemeConfig::default()).unwrap(),
        typed_config,
    );
    pump_open_until_loaded(&mut typed_app, &rx, vec![tlog], table("BENCH_TELEM"));
    assert_eq!(typed_app.error_message(), None);
    let bench = frame(&typed_app);
    assert_eq!(bench.height(), 1);
    assert_eq!(
        bench.column("reading").unwrap().u16().unwrap().get(0),
        Some(0x1234)
    );
    assert_eq!(
        bench.column("status").unwrap().str().unwrap().get(0),
        Some("OK")
    );
}

#[test]
fn mavlink_spec_runs_identically_through_custom_spec_route_and_reports_conflicts() {
    use datui::formats::Registry;

    let dir = tempfile::tempdir().unwrap();
    let spec_src =
        std::fs::read_to_string("crates/datui-lib/assets/format-specs/mavlink/mavlink.spec.toml")
            .unwrap()
            .replace("name = \"mavlink.tlog\"", "name = \"custom.telemetry\"")
            .replace("glob = \"*.tlog\"", "glob = \"*.ctlog\"")
            .replace(
                "definition_set = \"mavlink\"",
                "definition_set = \"custom_set\"",
            );
    std::fs::write(dir.path().join("custom.spec.toml"), spec_src).unwrap();
    std::fs::copy(
        "crates/datui-lib/assets/format-specs/mavlink/ardupilotmega.toml",
        dir.path().join("ardupilotmega.toml"),
    )
    .unwrap();
    // Add a conflicting definition for ID 30 (ATTITUDE) in a second default dialect.
    std::fs::write(
        dir.path().join("conflict.toml"),
        r#"
name = "conflict"
[[messages]]
id = 30
name = "ALT_ATTITUDE"
base_length = 4
payload_length = 4
values = { crc_extra = 1 }
fields = [{ name = "raw", type = "u4le", offset = 0 }]
"#,
    )
    .unwrap();
    std::fs::write(
        dir.path().join("definitions.toml"),
        r#"
[definition_sets.custom_set]
defaults = ["ardupilotmega", "conflict"]
files = { ardupilotmega = "ardupilotmega.toml", conflict = "conflict.toml" }
"#,
    )
    .unwrap();

    let ctlog = dir.path().join("run.ctlog");
    std::fs::copy("tests/fixtures/mavlink/sample.tlog", &ctlog).unwrap();

    let (tx, rx) = mpsc::channel();
    let mut app = App::new(tx, common::test_runtime());
    let formats = Registry::load(&[dir.path().to_path_buf()]);
    assert!(formats.errors.is_empty(), "{:?}", formats.errors);
    app.set_formats(formats);
    pump_open_until_loaded(&mut app, &rx, vec![ctlog], OpenOptions::default());
    assert_eq!(app.error_message(), None);

    let state = app.data_table_state.as_ref().unwrap();
    let timeline = state.format_read().unwrap().records.collect(6).unwrap();
    assert_eq!(timeline.height(), 6);
    // Row 2 (ID 30) is ambiguous between ardupilotmega and conflict -> raw & unverified.
    assert_eq!(
        timeline.column("message").unwrap().str().unwrap().get(2),
        None
    );
    assert_eq!(
        timeline
            .column("checksum_ok")
            .unwrap()
            .bool()
            .unwrap()
            .get(2),
        None
    );
    let notes: Vec<String> = state.notes().iter().map(|n| n.summary.clone()).collect();
    assert!(
        notes.iter().any(|n| n.contains("ambiguous definitions")),
        "{notes:?}"
    );
    assert_eq!(
        state.format_read().unwrap().records.definition_tables(),
        ["Messages", "HEARTBEAT", "STATUSTEXT"]
    );
}
