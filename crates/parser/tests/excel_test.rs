mod testutil;

use parser::{Format, JsonPointer, ParseConfig, excel::ExcelConfig};
use serde_json::json;
use testutil::{input_for_file, run_test};

const CELL_TYPES: &str = "tests/examples/excel/valid-cell-types.xlsx";
const REPORT_1904: &str = "tests/examples/excel/valid-1904-report.xlsx";

#[test]
fn every_sheet_is_parsed_with_format_inferred_from_extension() {
    let config = ParseConfig {
        filename: Some(CELL_TYPES.to_string()),
        add_record_offset: Some(JsonPointer("/_meta/offset".to_string())),
        add_values: [(
            JsonPointer("/_meta/file".to_string()),
            json!("valid-cell-types.xlsx"),
        )]
        .into(),
        ..Default::default()
    };

    let result = run_test(&config, input_for_file(CELL_TYPES));
    result.assert_success(5);
    insta::assert_json_snapshot!(result.parsed);
}

#[test]
fn sheets_are_selected_by_name() {
    let config = ParseConfig {
        format: Format::Excel(ExcelConfig {
            sheets: vec!["Lookup".to_string(), "Weekly_Backup".to_string()],
            ..Default::default()
        }),
        ..Default::default()
    };

    let result = run_test(&config, input_for_file(CELL_TYPES));
    result.assert_success(2);
    assert_eq!(
        json!([
            {"_meta": {"sheet": "Weekly_Backup", "row": 2}, "Market": "North", "Year": 2024},
            {"_meta": {"sheet": "Lookup", "row": 2}, "Key": "a", "Value": 1},
        ]),
        json!(result.parsed)
    );
}

#[test]
fn missing_sheet_is_an_error() {
    let config = ParseConfig {
        format: Format::Excel(ExcelConfig {
            sheets: vec!["Weekly".to_string()],
            ..Default::default()
        }),
        ..Default::default()
    };

    let result = run_test(&config, input_for_file(CELL_TYPES));
    result.assert_failure(0);
}

#[test]
fn start_cell_skips_title_rows_and_dates_use_1904_system() {
    let config = ParseConfig {
        format: Format::Excel(ExcelConfig {
            start_cell: Some("B3".to_string()),
            ..Default::default()
        }),
        ..Default::default()
    };

    let result = run_test(&config, input_for_file(REPORT_1904));
    result.assert_success(2);
    // The date-time is given the default offset (UTC) by the datetime sanitizer.
    assert_eq!(
        json!([
            {"_meta": {"sheet": "Report", "row": 4}, "Region": "West", "Day": "2024-06-21", "Amount": 10},
            {"_meta": {"sheet": "Report", "row": 5}, "Region": "East", "Day": "2024-06-22T06:00:00Z", "Amount": 20.5},
        ]),
        json!(result.parsed)
    );
}

#[test]
fn dates_follow_the_number_format_of_their_cell() {
    let path = "tests/examples/excel/valid-date-formats.xlsx";
    let config = ParseConfig {
        filename: Some(path.to_string()),
        ..Default::default()
    };

    let result = run_test(&config, input_for_file(path));
    result.assert_success(3);
    // calamine doesn't expose the format of the "Unknown" column, so its values decide.
    assert_eq!(
        json!([
            {
                "_meta": {"sheet": "Dates", "row": 2},
                "DateTime": "2024-06-21T14:30:00Z",
                "Custom DateTime": "2024-06-21T14:30:00Z",
                "Date": "2024-06-21",
                "Time": "12:00:00",
                "Custom Time": "12:00:00",
                "Unknown": "2024-06-21",
            },
            {
                "_meta": {"sheet": "Dates", "row": 3},
                "DateTime": "2024-06-22T00:00:00Z",
                "Custom DateTime": "2024-06-22T00:00:00Z",
                "Date": "2024-06-22",
                "Time": "06:00:00",
                "Custom Time": "06:00:00",
                "Unknown": "2024-06-22T06:00:00Z",
            },
            {
                "_meta": {"sheet": "Dates", "row": 4},
                "DateTime": "1899-12-31T12:00:00Z",
                "Custom DateTime": "1899-12-31T12:00:00Z",
                "Date": "1899-12-31",
                "Time": "00:00:00",
                "Custom Time": "00:00:00",
            },
        ]),
        json!(result.parsed)
    );
}

#[test]
fn columns_are_named_by_letter_without_headers() {
    let config = ParseConfig {
        format: Format::Excel(ExcelConfig {
            sheets: vec!["Weekly_Backup".to_string()],
            header_row: false,
            ..Default::default()
        }),
        ..Default::default()
    };

    let result = run_test(&config, input_for_file(CELL_TYPES));
    result.assert_success(2);
    assert_eq!(
        json!([
            {"_meta": {"sheet": "Weekly_Backup", "row": 1}, "A": "Market", "B": "Year"},
            {"_meta": {"sheet": "Weekly_Backup", "row": 2}, "A": "North", "B": 2024},
        ]),
        json!(result.parsed)
    );
}

#[test]
fn xls_and_xlsb_workbooks_are_parsed() {
    let config = ParseConfig {
        format: Format::Excel(ExcelConfig {
            header_row: false,
            ..Default::default()
        }),
        ..Default::default()
    };

    // forged-dimensions.xls claims about 1e12 cells. On Linux, a reader that
    // reserves memory from that claim aborts instead of producing these rows.
    for (path, duration) in [
        ("tests/examples/excel/calamine/date.xls", 10.632060185185185),
        (
            "tests/examples/excel/calamine/forged-dimensions.xls",
            10.632060185185185,
        ),
        ("tests/examples/excel/calamine/date.xlsb", 10.6320601851852),
    ] {
        let result = run_test(&config, input_for_file(path));
        result.assert_success(3);
        // A3 has a duration format, so it stays a number.
        assert_eq!(
            json!([
                {"_meta": {"sheet": "Sheet1", "row": 1}, "A": "2021-01-01", "B": 15},
                {"_meta": {"sheet": "Sheet1", "row": 2}, "A": "2021-01-02", "B": 16},
                {"_meta": {"sheet": "Sheet1", "row": 3}, "A": duration, "B": 17},
            ]),
            json!(result.parsed),
            "{path}"
        );
    }
}

#[test]
fn malformed_xls_fails_without_exhausting_memory() {
    let path = "tests/examples/excel/calamine/cfb_difat_oom.xls";
    let config = ParseConfig {
        format: Format::Excel(Default::default()),
        ..Default::default()
    };

    let result = run_test(&config, input_for_file(path));
    result.assert_failure(0);
}

#[test]
fn gzipped_workbooks_are_parsed() {
    let plain = run_test(
        &ParseConfig {
            filename: Some("reports/q3.xlsx".to_string()),
            ..Default::default()
        },
        input_for_file(CELL_TYPES),
    );
    plain.assert_success(5);

    // Compression is named by the file extension, or by an object store's Content-Encoding.
    for config in [
        ParseConfig {
            filename: Some("reports/q3.xlsx.gz".to_string()),
            ..Default::default()
        },
        ParseConfig {
            filename: Some("reports/q3.xlsx".to_string()),
            content_encoding: Some("gzip".to_string()),
            ..Default::default()
        },
    ] {
        let result = run_test(
            &config,
            input_for_file("tests/examples/excel/valid-cell-types.xlsx.gz"),
        );
        result.assert_success(5);
        assert_eq!(plain.parsed, result.parsed, "{config:?}");
    }
}

#[test]
fn zipped_workbooks_are_parsed_in_turn() {
    let config = ParseConfig {
        filename: Some("exports/workbooks.zip".to_string()),
        format: Format::Excel(Default::default()),
        add_record_offset: Some(JsonPointer("/_meta/offset".to_string())),
        ..Default::default()
    };

    let result = run_test(
        &config,
        input_for_file("tests/examples/excel/valid-workbooks.zip"),
    );
    result.assert_success(9);
    let meta: Vec<_> = result.parsed.iter().map(|doc| &doc["_meta"]).collect();
    insta::assert_json_snapshot!(meta, @r#"
    [
      {
        "offset": 0,
        "row": 2,
        "sheet": "Weekly Report [2026]"
      },
      {
        "offset": 1,
        "row": 3,
        "sheet": "Weekly Report [2026]"
      },
      {
        "offset": 2,
        "row": 5,
        "sheet": "Weekly Report [2026]"
      },
      {
        "offset": 3,
        "row": 2,
        "sheet": "Weekly_Backup"
      },
      {
        "offset": 4,
        "row": 2,
        "sheet": "Lookup"
      },
      {
        "offset": 5,
        "row": 2,
        "sheet": "Report"
      },
      {
        "offset": 6,
        "row": 3,
        "sheet": "Report"
      },
      {
        "offset": 7,
        "row": 4,
        "sheet": "Report"
      },
      {
        "offset": 8,
        "row": 5,
        "sheet": "Report"
      }
    ]
    "#);
}

#[test]
fn workbook_labelled_as_zip_is_parsed_whole() {
    // Some stores label every .xlsx as application/zip, which is technically true.
    for config in [
        ParseConfig {
            filename: Some("reports/q3.xlsx".to_string()),
            content_type: Some("application/zip".to_string()),
            ..Default::default()
        },
        ParseConfig {
            filename: Some("reports/q3.xlsx".to_string()),
            compression: parser::Compression::ZipArchive.into(),
            ..Default::default()
        },
    ] {
        let result = run_test(&config, input_for_file(CELL_TYPES));
        result.assert_success(5);
    }
}

#[test]
fn styles_beyond_excel_limits_are_an_error() {
    let path = "tests/examples/excel/invalid-long-font-name.xlsx";
    let config = ParseConfig {
        format: Format::Excel(Default::default()),
        ..Default::default()
    };

    let result = run_test(&config, input_for_file(path));
    result.assert_failure(0);
}

#[test]
fn part_beyond_size_limit_is_an_error() {
    let path = "tests/examples/excel/invalid-large-styles.xlsx";
    let config = ParseConfig {
        format: Format::Excel(Default::default()),
        ..Default::default()
    };

    let result = run_test(&config, input_for_file(path));
    result.assert_failure(0);
}

#[test]
fn non_workbook_content_is_an_error() {
    let path = "tests/examples/valid-utf-8.csv";
    let config = ParseConfig {
        format: Format::Excel(Default::default()),
        ..Default::default()
    };

    let result = run_test(&config, input_for_file(path));
    result.assert_failure(0);
}
