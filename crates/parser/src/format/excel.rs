//! Parser for Excel workbooks: .xlsx, .xlsm, .xlsb and .xls. File reading is done by the
//! `calamine` crate. This module adds sheet selection, header naming and the cell-to-JSON
//! type mapping.
//!
//! Each row of each selected sheet becomes one document, such as
//! `{"_meta": {"sheet": "Weekly", "row": 518}, "Year": 2026, "Active": true}`. `row` is the
//! 1-based row number shown in Excel. Rows of every sheet share one output stream, so the
//! record offsets added by the decorator count across all sheets of a workbook.
//!
//! Cells are typed from the type Excel stored for them. Types are never inferred from text,
//! so `"00123"` stays a string:
//!
//! - A number with a whole value becomes an integer, and any other number stays a number.
//! - Text and booleans map to JSON strings and booleans.
//! - A number with a date format becomes `"YYYY-MM-DD"`, `"HH:MM:SS"` or
//!   `"YYYY-MM-DDTHH:MM:SS"`, depending on whether the format shows a date, a time or both.
//!   Every value of a consistently formatted column then has the same shape, including a
//!   date-time at midnight. As in Excel, a part that the format doesn't show is left out.
//!   calamine exposes number formats only for .xlsx and .xlsm. In .xls and .xlsb workbooks the
//!   value decides instead: a whole number is a date, a value below 1 is a time, and any other
//!   value is a date-time.
//! - Excel stores no timezone, so the datetime sanitizer applies the configured default offset
//!   to date-times, as it does for CSV.
//! - A number with a duration format, such as `[h]:mm`, or a date format but a value outside
//!   Excel's date range, stays a number.
//! - An error such as `#N/A` becomes `null`, and the number of error cells is logged per sheet.
//! - A formula cell holds the value Excel last saved. Formulas are never evaluated.
//! - An empty cell is omitted, and a row with no non-empty cells is skipped.
//!
//! The header row is the first non-empty row at or below the configured start cell. An empty
//! header is named after its column letter, as are cells beyond the last header. A repeated
//! name gets a numeric suffix: the second `Market` becomes `Market_2`.
//!
//! .xlsx and .xlsb sheets are streamed cell by cell, so memory doesn't grow with the number of
//! rows. calamine's cell readers borrow the workbook, so they run on a separate thread that
//! owns it, and rows are passed back over a bounded channel. An .xls workbook is read whole:
//! calamine parses every sheet when it opens the file, before sheets are selected, so its
//! memory grows with the used area of all its sheets.
//!
//! A row holds at most one cell per column and `MAX_ROW_TEXT_BYTES` of text, and a cell at most
//! Excel's 32,767 characters. calamine reads a cell's whole text before these limits are
//! checked, so one oversized cell is still read into memory before the parse fails.
use super::{Input, Output, ParseError, Parser};
use crate::config::excel::ExcelConfig;
use calamine::Reader as _;
use serde_json::{Map, Value};
use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::io::{self, BufReader, Seek};
use std::sync::mpsc;

/// Maximum number of columns, which is also Excel's own limit (column `XFD`).
const MAX_COLUMNS: u32 = 16_384;

/// Maximum number of rows, which is also Excel's own limit.
const MAX_ROWS: u32 = 1_048_576;

/// Maximum number of characters in a cell's text, which is also Excel's own limit.
const MAX_CELL_CHARS: usize = 32_767;

/// Maximum total bytes of text in one row. Excel allows a row of 16,384 cells of 32,767
/// characters each, which is gigabytes, so this is far below Excel's own limits but far above
/// any real row.
const MAX_ROW_TEXT_BYTES: usize = 64 * 1024 * 1024;

/// Maximum uncompressed size of a workbook's shared strings table. calamine holds the whole
/// table in memory, unlike sheets, which are streamed. The in-memory table is typically 1-2
/// times the size of its XML.
const MAX_SHARED_STRINGS_BYTES: u64 = 256 * 1024 * 1024;

/// Maximum uncompressed size of the other parts calamine holds in memory whole: styles,
/// workbook, theme and relationships. These are kilobytes to a few megabytes in real workbooks.
const MAX_WHOLE_PART_BYTES: u64 = 64 * 1024 * 1024;

/// Maximum number of cell formats in styles.xml. calamine builds a `Style` for each one, with
/// its own copy of the font and number format text, so memory grows with the number of formats
/// times the length of that text. Excel itself allows 65,490 formats.
const MAX_CELL_FORMATS: usize = 65_536;

/// Maximum length of any attribute value in styles.xml, such as a font name or number format.
/// Excel caps font names at 31 characters and number formats at 255. Together with
/// `MAX_CELL_FORMATS`, this bounds calamine's copies at roughly 150MB.
const MAX_STYLE_ATTRIBUTE_BYTES: usize = 1024;

/// Number of rows buffered between the reader thread and the consumer.
const ROW_CHANNEL_CAPACITY: usize = 256;

/// Excel serial values at or above this are past 9999-12-31, Excel's last valid date.
const MAX_DATE_SERIAL: f64 = 2_958_466.0;

/// Integers outside of this range can't be represented exactly as a JSON number by many
/// consumers, so whole-valued floats beyond it stay floats.
const MAX_SAFE_INTEGER: f64 = 9_007_199_254_740_992.0; // 2^53

/// Magic bytes of the Compound File Binary format used by .xls workbooks.
const CFB_MAGIC: [u8; 8] = [0xD0, 0xCF, 0x11, 0xE0, 0xA1, 0xB1, 0x1A, 0xE1];

/// Key of the object that holds `sheet` and `row`. The decorator adds `file` and `offset` to it.
const META_KEY: &str = "_meta";

pub fn new_parser(config: ExcelConfig) -> Box<dyn Parser> {
    Box::new(ExcelParser { config })
}

struct ExcelParser {
    config: ExcelConfig,
}

/// Errors are sent from the reader thread, so they must be `Send`. Errors from calamine are
/// converted to strings for that reason.
#[derive(Debug, thiserror::Error)]
pub enum ExcelError {
    #[error(
        "invalid startCell '{0}': must be a cell reference such as 'A1' or 'B3', without a sheet name"
    )]
    InvalidStartCell(String),

    #[error("the file is not an Excel workbook (.xlsx, .xlsm, .xlsb or .xls): {0}")]
    NotAWorkbook(String),

    #[error("failed to open Excel workbook: {0}")]
    Open(String),

    #[error("sheet '{name}' was not found in the workbook. Available sheets are: {available}")]
    SheetNotFound { name: String, available: String },

    #[error(
        "the workbook part '{part}' is {size} bytes uncompressed, which is larger than the {limit} byte maximum"
    )]
    PartTooLarge { part: String, size: u64, limit: u64 },

    #[error("the workbook's styles exceed Excel's own limits: {reason}")]
    StylesBeyondExcelLimits { reason: String },

    #[error(
        "cell at row {row}, column {col} of sheet '{sheet}' is beyond Excel's maximum of {MAX_ROWS} rows and {MAX_COLUMNS} columns"
    )]
    CellOutOfRange { sheet: String, row: u64, col: u64 },

    #[error(
        "cell at row {row}, column {col} of sheet '{sheet}' is longer than Excel's maximum of {MAX_CELL_CHARS} characters"
    )]
    CellTooLong { sheet: String, row: u64, col: u64 },

    #[error("row {row} of sheet '{sheet}' has more than Excel's maximum of {MAX_COLUMNS} cells")]
    TooManyCells { sheet: String, row: u64 },

    #[error("row {row} of sheet '{sheet}' holds more than {MAX_ROW_TEXT_BYTES} bytes of text")]
    RowTooLarge { sheet: String, row: u64 },

    #[error("failed to read sheet '{sheet}': {message}")]
    Read { sheet: String, message: String },

    #[error("failed to read Excel workbook: {0}")]
    Io(#[from] io::Error),

    #[error("the Excel reader thread panicked")]
    ReaderPanicked,
}

impl From<ExcelError> for ParseError {
    fn from(err: ExcelError) -> ParseError {
        ParseError::Parse(Box::new(err))
    }
}

impl Parser for ExcelParser {
    /// .xlsx, .xlsm and .xlsb workbooks are zip packages, which always hold
    /// `[Content_Types].xml` at their root. A zip without it is an archive of files.
    fn is_own_archive(&self, archive: &zip::ZipArchive<File>) -> bool {
        archive.index_for_name("[Content_Types].xml").is_some()
    }

    fn parse(&self, content: Input) -> Result<Output, ParseError> {
        let start = match self.config.start_cell.as_deref() {
            Some(cell) => parse_cell_reference(cell)
                .ok_or_else(|| ExcelError::InvalidStartCell(cell.to_string()))?,
            None => (0, 0),
        };
        let (prefix, content) = content.peek(CFB_MAGIC.len())?;
        let workbook = open_workbook(content.into_file()?, &prefix)?;
        let sheets = select_sheets(&workbook.worksheet_names(), &self.config.sheets)?;
        let header_row = self.config.header_row;

        let (tx, rx) = mpsc::sync_channel(ROW_CHANNEL_CAPACITY);
        let span = tracing::Span::current();
        let handle = std::thread::Builder::new()
            .name("excel-reader".to_string())
            .spawn(move || {
                let _guard = span.enter();
                if let Err(err) = read_sheets(workbook, sheets, start, header_row, &tx) {
                    // The consumer may have stopped reading, in which case there's no one
                    // left to report to.
                    let _ = tx.send(Err(err));
                }
            })?;

        Ok(Box::new(RowIter {
            rx,
            handle: Some(handle),
        }))
    }
}

/// Receives rows from the reader thread. Dropping it disconnects the channel, which stops the
/// reader at its next send.
struct RowIter {
    rx: mpsc::Receiver<Result<Value, ExcelError>>,
    handle: Option<std::thread::JoinHandle<()>>,
}

impl Iterator for RowIter {
    type Item = Result<Value, ParseError>;

    fn next(&mut self) -> Option<Self::Item> {
        match self.rx.recv() {
            Ok(Ok(row)) => Some(Ok(row)),
            Ok(Err(err)) => Some(Err(err.into())),
            // The reader finished and dropped its sender. A panic also drops the sender, so
            // join the thread to tell the two apart.
            Err(mpsc::RecvError) => match self.handle.take()?.join() {
                Ok(()) => None,
                Err(_) => Some(Err(ExcelError::ReaderPanicked.into())),
            },
        }
    }
}

enum Workbook {
    Xlsx(calamine::Xlsx<BufReader<File>>),
    Xlsb(calamine::Xlsb<BufReader<File>>),
    Xls(calamine::Xls<BufReader<File>>),
}

impl Workbook {
    /// Names of the sheets that hold cells, in workbook order. Chart sheets, dialog sheets and
    /// macro sheets are excluded.
    fn worksheet_names(&self) -> Vec<String> {
        let sheets = match self {
            Workbook::Xlsx(wb) => wb.sheets_metadata(),
            Workbook::Xlsb(wb) => wb.sheets_metadata(),
            Workbook::Xls(wb) => wb.sheets_metadata(),
        };
        sheets
            .iter()
            .filter(|sheet| sheet.typ == calamine::SheetType::WorkSheet)
            .map(|sheet| sheet.name.clone())
            .collect()
    }
}

/// Detects the workbook format from the file's content rather than its name, since files are
/// often named inconsistently. `prefix` is the start of the file, from `Input::peek`.
fn open_workbook(mut file: File, prefix: &[u8]) -> Result<Workbook, ExcelError> {
    if prefix == CFB_MAGIC {
        let wb = open_with(|| calamine::Xls::new(BufReader::new(file)))?;
        return Ok(Workbook::Xls(wb));
    }

    let mut archive = zip::ZipArchive::new(file.try_clone()?)
        .map_err(|err| ExcelError::NotAWorkbook(err.to_string()))?;
    check_whole_read_parts(&mut archive)?;
    let is_xlsb = archive
        .file_names()
        .filter_map(Result::ok)
        .any(|name| normalize_part_name(&name) == "xl/workbook.bin");
    drop(archive);
    file.rewind()?;

    let reader = BufReader::new(file);
    if is_xlsb {
        Ok(Workbook::Xlsb(open_with(|| calamine::Xlsb::new(reader))?))
    } else {
        Ok(Workbook::Xlsx(open_with(|| calamine::Xlsx::new(reader))?))
    }
}

/// Runs a calamine constructor. calamine can panic on a malformed workbook while opening it,
/// on this thread rather than the reader thread, so a panic is caught and reported as an error.
fn open_with<T, E: std::fmt::Display>(
    open: impl FnOnce() -> Result<T, E>,
) -> Result<T, ExcelError> {
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(open)) {
        Ok(Ok(workbook)) => Ok(workbook),
        Ok(Err(err)) => Err(ExcelError::Open(err.to_string())),
        Err(panic) => {
            let message = panic
                .downcast_ref::<&str>()
                .map(|s| s.to_string())
                .or_else(|| panic.downcast_ref::<String>().cloned())
                .unwrap_or_else(|| "unknown panic".to_string());
            Err(ExcelError::Open(format!(
                "the workbook is malformed: {message}"
            )))
        }
    }
}

/// Checks the parts calamine reads whole into memory before it opens the workbook. Each part's
/// declared uncompressed size must pass `check_part_size`. The zip reader enforces declared
/// sizes, so a part can't inflate beyond what it declares. Every styles.xml is also scanned,
/// because calamine's memory for it grows faster than its size (see `MAX_CELL_FORMATS`).
///
/// Part names are compared as calamine looks them up: ignoring ASCII case, with `\` or `/`
/// as the separator. calamine finds the workbook part through `_rels/.rels`, so that part is
/// limited under whatever name it has.
fn check_whole_read_parts<R: io::Read + Seek>(
    archive: &mut zip::ZipArchive<R>,
) -> Result<(), ExcelError> {
    let mut parts = Vec::with_capacity(archive.len());
    for idx in 0..archive.len() {
        let entry = archive
            .by_index_raw(idx)
            .map_err(|err| ExcelError::NotAWorkbook(err.to_string()))?;
        // calamine looks up UTF-8 paths, so it never reads an entry whose name isn't UTF-8.
        let Ok(name) = entry.name() else {
            continue;
        };
        let name = normalize_part_name(&name);
        check_part_size(&name, None, entry.size())?;
        parts.push((idx, name, entry.size()));
    }

    // `_rels/.rels` passed its size check above, so it's safe to read whole.
    let workbook_part = match parts.iter().find(|(_, name, _)| name == "_rels/.rels") {
        Some((idx, _, _)) => {
            let entry = archive
                .by_index(*idx)
                .map_err(|err| ExcelError::NotAWorkbook(err.to_string()))?;
            office_document_part(BufReader::new(entry))?
        }
        None => None,
    };

    for (idx, name, size) in parts {
        check_part_size(&name, workbook_part.as_deref(), size)?;
        if name.rsplit('/').next() == Some("styles.xml") {
            let entry = archive
                .by_index(idx)
                .map_err(|err| ExcelError::NotAWorkbook(err.to_string()))?;
            check_styles(BufReader::new(entry))?;
        }
    }
    Ok(())
}

/// Normalizes a zip entry name for comparison, as calamine does when it looks up a part.
fn normalize_part_name(name: &str) -> String {
    name.replace('\\', "/").to_ascii_lowercase()
}

/// Returns the normalized name of the workbook part, from the `officeDocument` relationship
/// in `_rels/.rels`.
fn office_document_part(reader: impl io::BufRead) -> Result<Option<String>, ExcelError> {
    let invalid = |err: String| ExcelError::Open(format!("invalid _rels/.rels: {err}"));
    let mut xml = quick_xml::Reader::from_reader(reader);
    xml.config_mut().check_end_names = false;
    let mut buf = Vec::new();

    loop {
        buf.clear();
        let start = match xml
            .read_event_into(&mut buf)
            .map_err(|err| invalid(err.to_string()))?
        {
            quick_xml::events::Event::Start(start) | quick_xml::events::Event::Empty(start) => {
                start
            }
            quick_xml::events::Event::Eof => return Ok(None),
            _ => continue,
        };
        if start.local_name().as_ref() != "Relationship" {
            continue;
        }

        let mut is_office_document = false;
        let mut target = None;
        for attribute in start.attributes() {
            let attribute = attribute.map_err(|err| invalid(err.to_string()))?;
            let value = attribute
                .normalized_value(quick_xml::XmlVersion::Implicit1_0)
                .map_err(|err| invalid(err.to_string()))?;
            match attribute.key.local_name().as_ref() {
                "Type" => is_office_document = value.ends_with("/relationships/officeDocument"),
                "Target" => target = Some(value.into_owned()),
                _ => {}
            }
        }
        if let (true, Some(target)) = (is_office_document, target) {
            let target = normalize_part_name(&target);
            return Ok(Some(target.trim_start_matches('/').to_string()));
        }
    }
}

/// Checks the uncompressed `size` of a part that calamine reads whole. Parts that are streamed
/// (worksheets) or never read (such as pivot caches and images) have no limit. `name` and
/// `workbook_part` are normalized by `normalize_part_name`.
fn check_part_size(name: &str, workbook_part: Option<&str>, size: u64) -> Result<(), ExcelError> {
    let file = name.rsplit('/').next().unwrap_or(name);

    let limit = if file.starts_with("sharedstrings.") {
        MAX_SHARED_STRINGS_BYTES
    } else if file.starts_with("styles.")
        || file.starts_with("workbook.")
        || Some(name) == workbook_part
        || name.contains("/theme/")
        || file.ends_with(".rels")
        || file == "[content_types].xml"
    {
        MAX_WHOLE_PART_BYTES
    } else {
        return Ok(());
    };

    if size > limit {
        return Err(ExcelError::PartTooLarge {
            part: name.to_string(),
            size,
            limit,
        });
    }
    Ok(())
}

/// Scans styles.xml against Excel's own limits on the number of cell formats and the length of
/// their text, which bound the memory calamine uses for it.
fn check_styles(reader: impl io::BufRead) -> Result<(), ExcelError> {
    let beyond = |reason: String| ExcelError::StylesBeyondExcelLimits { reason };
    let mut xml = quick_xml::Reader::from_reader(reader);
    // calamine reads styles.xml without checking end tags, so this scan doesn't either.
    xml.config_mut().check_end_names = false;
    let mut buf = Vec::new();
    let mut in_cell_xfs = false;
    let mut cell_formats = 0usize;

    loop {
        buf.clear();
        let event = xml
            .read_event_into(&mut buf)
            .map_err(|err| ExcelError::Open(format!("invalid styles.xml: {err}")))?;

        let (start, is_empty) = match event {
            quick_xml::events::Event::Start(start) => (start, false),
            quick_xml::events::Event::Empty(start) => (start, true),
            quick_xml::events::Event::End(end) => {
                if end.local_name().as_ref() == "cellXfs" {
                    in_cell_xfs = false;
                }
                continue;
            }
            quick_xml::events::Event::Eof => return Ok(()),
            _ => continue,
        };

        for attribute in start.attributes() {
            let attribute =
                attribute.map_err(|err| ExcelError::Open(format!("invalid styles.xml: {err}")))?;
            if attribute.value.len() > MAX_STYLE_ATTRIBUTE_BYTES {
                return Err(beyond(format!(
                    "an attribute value is {} bytes, more than {MAX_STYLE_ATTRIBUTE_BYTES}",
                    attribute.value.len()
                )));
            }
        }

        match start.local_name().as_ref() {
            "cellXfs" if !is_empty => in_cell_xfs = true,
            "xf" if in_cell_xfs => {
                cell_formats += 1;
                if cell_formats > MAX_CELL_FORMATS {
                    return Err(beyond(format!("more than {MAX_CELL_FORMATS} cell formats")));
                }
            }
            _ => {}
        }
    }
}

/// Returns the sheets to read, in workbook order. Names are matched exactly.
fn select_sheets(available: &[String], selected: &[String]) -> Result<Vec<String>, ExcelError> {
    if selected.is_empty() {
        return Ok(available.to_vec());
    }
    if let Some(missing) = selected.iter().find(|name| !available.contains(name)) {
        return Err(ExcelError::SheetNotFound {
            name: missing.clone(),
            available: available
                .iter()
                .map(|name| format!("'{name}'"))
                .collect::<Vec<_>>()
                .join(", "),
        });
    }
    Ok(available
        .iter()
        .filter(|name| selected.contains(name))
        .cloned()
        .collect())
}

/// Reads each sheet in turn, sending each row as it's completed. Returns early, without error,
/// if the consumer has hung up.
fn read_sheets(
    mut workbook: Workbook,
    sheets: Vec<String>,
    start: (u32, u32),
    header_row: bool,
    tx: &mpsc::SyncSender<Result<Value, ExcelError>>,
) -> Result<(), ExcelError> {
    for sheet in sheets {
        let read_err = |message: String| ExcelError::Read {
            sheet: sheet.clone(),
            message,
        };
        let mut rows = RowBuilder::new(sheet.clone(), start, header_row);

        let sent = match &mut workbook {
            Workbook::Xlsx(wb) => {
                let mut reader = wb
                    .worksheet_cells_reader(&sheet)
                    .map_err(|err| read_err(err.to_string()))?;
                let date_parts: Vec<Option<DateParts>> = reader
                    .styles()
                    .iter()
                    .map(|style| date_parts(&style.number_format.as_ref()?.format_code))
                    .collect();
                send_rows(&mut rows, tx, || {
                    Ok(reader
                        .next_cell_with_style_id()
                        .map_err(|err| read_err(err.to_string()))?
                        .map(|(cell, style_id)| {
                            let data = calamine::Data::from(cell.get_value().clone());
                            let parts = date_parts.get(style_id).copied().flatten();
                            (cell.get_position(), cell_from_data(data, parts))
                        }))
                })?
            }
            Workbook::Xlsb(wb) => {
                let mut reader = wb
                    .worksheet_cells_reader(&sheet)
                    .map_err(|err| read_err(err.to_string()))?;
                send_rows(&mut rows, tx, || {
                    Ok(reader
                        .next_cell()
                        .map_err(|err| read_err(err.to_string()))?
                        .map(|cell| {
                            let data = calamine::Data::from(cell.get_value().clone());
                            (cell.get_position(), cell_from_data(data, None))
                        }))
                })?
            }
            Workbook::Xls(wb) => {
                let range = wb
                    .worksheet_range(&sheet)
                    .map_err(|err| read_err(err.to_string()))?;
                let (first_row, first_col) = range.start().unwrap_or((0, 0));
                let mut cells = range.used_cells();
                send_rows(&mut rows, tx, || {
                    Ok(cells.next().map(|(row, col, data)| {
                        (
                            (first_row + row as u32, first_col + col as u32),
                            cell_from_data(data.clone(), None),
                        )
                    }))
                })?
            }
        };
        if !sent {
            return Ok(());
        }

        if rows.error_cells > 0 {
            tracing::warn!(
                sheet = %sheet,
                error_cells = rows.error_cells,
                "sheet contains error cells (such as #N/A or #REF!), which were output as null"
            );
        }
    }
    Ok(())
}

/// Drains `next_cell` through `rows`, sending each completed row. Returns false if the consumer
/// has hung up.
fn send_rows(
    rows: &mut RowBuilder,
    tx: &mpsc::SyncSender<Result<Value, ExcelError>>,
    mut next_cell: impl FnMut() -> Result<Option<((u32, u32), Cell)>, ExcelError>,
) -> Result<bool, ExcelError> {
    while let Some(((row, col), cell)) = next_cell()? {
        if let Some(doc) = rows.push(row, col, cell)? {
            if tx.send(Ok(doc)).is_err() {
                return Ok(false);
            }
        }
    }
    if let Some(doc) = rows.finish() {
        if tx.send(Ok(doc)).is_err() {
            return Ok(false);
        }
    }
    Ok(true)
}

/// A cell, reduced to what output and header naming need.
#[derive(Debug, Clone, PartialEq)]
enum Cell {
    Empty,
    Error(calamine::CellErrorType),
    Value(Value),
}

impl Cell {
    /// The text used when this cell is a header. Non-text headers use their JSON text form.
    fn header_text(self) -> Option<String> {
        match self {
            Cell::Empty => None,
            Cell::Error(err) => Some(err.to_string()),
            Cell::Value(Value::String(s)) if s.is_empty() => None,
            Cell::Value(Value::String(s)) => Some(s),
            Cell::Value(other) => Some(other.to_string()),
        }
    }
}

/// Maps a cell to JSON. Cells from the streaming .xlsx and .xlsb readers arrive as `DataRef`
/// and are converted with `calamine::Data::from`, so every format goes through this one mapping.
/// `parts` is what the cell's number format shows, if known.
fn cell_from_data(data: calamine::Data, parts: Option<DateParts>) -> Cell {
    match data {
        calamine::Data::Int(i) => Cell::Value(Value::from(i)),
        calamine::Data::Float(f) => Cell::Value(float_to_json(f)),
        calamine::Data::String(s)
        | calamine::Data::DateTimeIso(s)
        | calamine::Data::DurationIso(s) => Cell::Value(Value::String(s)),
        calamine::Data::Bool(b) => Cell::Value(Value::Bool(b)),
        calamine::Data::DateTime(dt) => Cell::Value(datetime_to_json(&dt, parts)),
        calamine::Data::Error(err) => Cell::Error(err),
        calamine::Data::Empty => Cell::Empty,
    }
}

/// Excel stores every number as a 64-bit float, including those shown as integers.
fn float_to_json(f: f64) -> Value {
    if f.fract() == 0.0 && f.abs() < MAX_SAFE_INTEGER {
        Value::from(f as i64)
    } else {
        // NaN and infinities can't be stored in a workbook, but map to null if they appear.
        serde_json::Number::from_f64(f)
            .map(Value::Number)
            .unwrap_or(Value::Null)
    }
}

/// Which parts of a date-time a number format shows.
#[derive(Debug, Clone, Copy, PartialEq)]
enum DateParts {
    Date,
    Time,
    DateTime,
}

/// Returns the parts shown by a number format code such as `m/d/yy h:mm`, or None if it shows
/// neither a date nor a time. calamine has already decided whether a cell is a date, so this
/// only needs to tell the kinds of date format apart.
fn date_parts(format_code: &str) -> Option<DateParts> {
    // calamine reports `General` for built-in formats whose code it doesn't know, which include
    // the East Asian date formats.
    if format_code.eq_ignore_ascii_case("general") {
        return None;
    }

    let mut date = false;
    let mut time = false;
    // Lengths of the current and longest runs of `m`.
    let mut m_run = 0;
    let mut longest_m_run = 0;

    let mut chars = format_code.chars();
    while let Some(c) = chars.next() {
        let c = c.to_ascii_lowercase();
        m_run = if c == 'm' { m_run + 1 } else { 0 };
        longest_m_run = longest_m_run.max(m_run);

        match c {
            // Quoted text, and locales, colors or conditions in brackets.
            '"' => _ = chars.find(|c| *c == '"'),
            '[' => _ = chars.find(|c| *c == ']'),
            // The next character is a literal, a width to skip, or a fill.
            '\\' | '_' | '*' => _ = chars.next(),
            // Later sections are for negative numbers, zero and text.
            ';' => break,
            // `e`, `g` and `b` are the era year, era name and Buddhist year.
            'y' | 'd' | 'e' | 'g' | 'b' => date = true,
            'h' | 's' => time = true,
            _ => (),
        }
    }

    // `m` and `mm` are minutes in a format with hours or seconds, and otherwise a month. Longer
    // runs are always a month name. The `m` of `AM/PM` is always accompanied by an hour.
    if longest_m_run > 2 || (longest_m_run > 0 && !time) {
        date = true;
    }

    match (date, time) {
        (true, true) => Some(DateParts::DateTime),
        (true, false) => Some(DateParts::Date),
        (false, true) => Some(DateParts::Time),
        (false, false) => None,
    }
}

/// Maps a date to a string holding `parts`. If they're unknown, they're guessed from the value.
fn datetime_to_json(dt: &calamine::ExcelDateTime, parts: Option<DateParts>) -> Value {
    let serial = dt.as_f64();
    if dt.is_duration() || !(0.0..MAX_DATE_SERIAL).contains(&serial) {
        return float_to_json(serial);
    }
    let Some(datetime) = dt.as_datetime() else {
        return float_to_json(serial);
    };

    let parts = parts.unwrap_or(if serial < 1.0 {
        DateParts::Time
    } else if serial.fract() == 0.0 {
        DateParts::Date
    } else {
        DateParts::DateTime
    });
    let format = match parts {
        DateParts::Date => "%Y-%m-%d",
        DateParts::Time => "%H:%M:%S%.f",
        DateParts::DateTime => "%Y-%m-%dT%H:%M:%S%.f",
    };
    Value::String(datetime.format(format).to_string())
}

/// Parses an A1-style reference such as `B3` into a 0-based `(row, column)`. `$` markers, as
/// in `$B$3`, are allowed.
fn parse_cell_reference(reference: &str) -> Option<(u32, u32)> {
    let reference = reference.trim().replace('$', "");
    let split = reference.find(|c: char| c.is_ascii_digit())?;
    let (letters, digits) = reference.split_at(split);

    if letters.is_empty() || letters.len() > 3 || !letters.chars().all(|c| c.is_ascii_alphabetic())
    {
        return None;
    }
    let col = letters.chars().fold(0u32, |acc, c| {
        acc * 26 + (c.to_ascii_uppercase() as u32 - 'A' as u32 + 1)
    });

    if !digits.chars().all(|c| c.is_ascii_digit()) {
        return None;
    }
    let row: u32 = digits.parse().ok()?;

    if row == 0 || row > MAX_ROWS || col > MAX_COLUMNS {
        return None;
    }
    Some((row - 1, col - 1))
}

/// Returns the letters of a 0-based column index: 0 is `A`, 26 is `AA`.
fn column_letters(col: u32) -> String {
    let mut letters = Vec::new();
    let mut n = col + 1;
    while n > 0 {
        let rem = (n - 1) % 26;
        letters.push(b'A' + rem as u8);
        n = (n - 1) / 26;
    }
    letters.reverse();
    String::from_utf8(letters).unwrap()
}

/// Assembles a sheet's cells into documents. Cells must arrive grouped by row, as calamine's
/// readers produce them. A row is complete when a cell from another row arrives, or when the
/// sheet ends.
struct RowBuilder {
    sheet: String,
    start: (u32, u32),
    /// True until the header row has been consumed. Always false if the sheet has no headers.
    awaiting_headers: bool,
    columns: ColumnNames,
    row: Option<u32>,
    cells: Vec<(u32, Cell)>,
    /// Bytes of text in `cells`.
    text_bytes: usize,
    error_cells: u64,
}

impl RowBuilder {
    fn new(sheet: String, start: (u32, u32), header_row: bool) -> Self {
        RowBuilder {
            sheet,
            start,
            awaiting_headers: header_row,
            columns: ColumnNames::new(start.1),
            row: None,
            cells: Vec::new(),
            text_bytes: 0,
            error_cells: 0,
        }
    }

    /// Adds a cell, returning the previous row's document if this cell begins a new row.
    fn push(&mut self, row: u32, col: u32, cell: Cell) -> Result<Option<Value>, ExcelError> {
        if row >= MAX_ROWS || col >= MAX_COLUMNS {
            return Err(ExcelError::CellOutOfRange {
                sheet: self.sheet.clone(),
                row: row as u64 + 1,
                col: col as u64 + 1,
            });
        }
        if row < self.start.0 || col < self.start.1 || cell == Cell::Empty {
            return Ok(None);
        }
        let text_bytes = match &cell {
            Cell::Value(Value::String(text)) => text.len(),
            _ => 0,
        };
        // Text of at most MAX_CELL_CHARS bytes can't have more characters than that, so only
        // longer text is counted.
        if let Cell::Value(Value::String(text)) = &cell
            && text_bytes > MAX_CELL_CHARS
            && text.chars().count() > MAX_CELL_CHARS
        {
            return Err(ExcelError::CellTooLong {
                sheet: self.sheet.clone(),
                row: row as u64 + 1,
                col: col as u64 + 1,
            });
        }

        let completed = if self.row != Some(row) {
            self.finish()
        } else {
            None
        };
        // A row has at most one cell per column, but a crafted sheet can repeat a cell
        // reference without limit, and `finish` merges repeats only when the row ends.
        if self.cells.len() >= MAX_COLUMNS as usize {
            return Err(ExcelError::TooManyCells {
                sheet: self.sheet.clone(),
                row: row as u64 + 1,
            });
        }
        self.text_bytes += text_bytes;
        if self.text_bytes > MAX_ROW_TEXT_BYTES {
            return Err(ExcelError::RowTooLarge {
                sheet: self.sheet.clone(),
                row: row as u64 + 1,
            });
        }
        self.row = Some(row);
        self.cells.push((col, cell));
        Ok(completed)
    }

    /// Completes the current row, returning its document. The header row and empty rows
    /// produce no document.
    fn finish(&mut self) -> Option<Value> {
        let row = self.row.take()?;
        let cells = std::mem::take(&mut self.cells);
        self.text_bytes = 0;
        if cells.is_empty() {
            return None;
        }

        if self.awaiting_headers {
            self.awaiting_headers = false;
            for (col, cell) in cells {
                if let Some(text) = cell.header_text() {
                    self.columns.set(col, text);
                }
            }
            return None;
        }

        let mut doc = Map::with_capacity(cells.len() + 1);
        let mut meta = Map::with_capacity(2);
        meta.insert("sheet".to_string(), Value::String(self.sheet.clone()));
        meta.insert("row".to_string(), Value::from(row + 1));
        doc.insert(META_KEY.to_string(), Value::Object(meta));

        for (col, cell) in cells {
            let value = match cell {
                Cell::Value(value) => value,
                Cell::Error(_) => {
                    self.error_cells += 1;
                    Value::Null
                }
                Cell::Empty => continue,
            };
            doc.insert(self.columns.get(col).to_string(), value);
        }
        Some(Value::Object(doc))
    }
}

/// Unique property names for a sheet's columns. Names are taken from the header row when set
/// there, and from the column letters otherwise.
struct ColumnNames {
    first_col: u32,
    /// Indexed by column, relative to `first_col`.
    names: Vec<Option<String>>,
    used: HashSet<String>,
    /// The next suffix to try for each repeated name, so repeats don't rescan suffixes.
    next_suffix: HashMap<String, u32>,
}

impl ColumnNames {
    fn new(first_col: u32) -> Self {
        // `_meta` is reserved for row metadata, so a column with that header is renamed.
        let used = HashSet::from([META_KEY.to_string()]);
        ColumnNames {
            first_col,
            names: Vec::new(),
            used,
            next_suffix: HashMap::new(),
        }
    }

    fn set(&mut self, col: u32, name: String) {
        let name = self.unique(name);
        *self.slot(col) = Some(name);
    }

    /// Returns the column's name, assigning its column letters if it has no header.
    fn get(&mut self, col: u32) -> &str {
        if self.slot(col).is_none() {
            let name = self.unique(column_letters(col));
            *self.slot(col) = Some(name);
        }
        self.slot(col).as_deref().unwrap()
    }

    fn slot(&mut self, col: u32) -> &mut Option<String> {
        let idx = (col - self.first_col) as usize;
        if idx >= self.names.len() {
            self.names.resize(idx + 1, None);
        }
        &mut self.names[idx]
    }

    fn unique(&mut self, base: String) -> String {
        if self.used.insert(base.clone()) {
            return base;
        }
        let next = self.next_suffix.entry(base.clone()).or_insert(2);
        loop {
            let candidate = format!("{base}_{next}");
            *next += 1;
            if self.used.insert(candidate.clone()) {
                return candidate;
            }
        }
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use serde_json::json;

    #[test]
    fn cell_references_are_parsed() {
        assert_eq!(Some((0, 0)), parse_cell_reference("A1"));
        assert_eq!(Some((2, 1)), parse_cell_reference("b3"));
        assert_eq!(Some((2, 1)), parse_cell_reference("$B$3"));
        assert_eq!(
            Some((1_048_575, 16_383)),
            parse_cell_reference("XFD1048576")
        );

        for invalid in [
            "",
            "A",
            "1",
            "A0",
            "XFE1",
            "A1048577",
            "AAAA1",
            "Sheet1!A1",
            "A1B",
        ] {
            assert_eq!(None, parse_cell_reference(invalid), "{invalid}");
        }
    }

    #[test]
    fn column_letters_are_generated() {
        let letters: Vec<String> = [0, 25, 26, 51, 701, 702, 16_383]
            .into_iter()
            .map(column_letters)
            .collect();
        assert_eq!(vec!["A", "Z", "AA", "AZ", "ZZ", "AAA", "XFD"], letters);
    }

    #[test]
    fn numbers_are_mapped() {
        assert_eq!(json!(2026), float_to_json(2026.0));
        assert_eq!(json!(-3), float_to_json(-3.0));
        assert_eq!(json!(0.0542), float_to_json(0.0542));
        assert_eq!(json!(1e300), float_to_json(1e300));
        assert_eq!(json!(null), float_to_json(f64::NAN));
    }

    #[test]
    fn datetimes_are_mapped() {
        let date = |serial, is_1904| {
            datetime_to_json(
                &calamine::ExcelDateTime::new(
                    serial,
                    calamine::ExcelDateTimeType::DateTime,
                    is_1904,
                ),
                None,
            )
        };
        assert_eq!(json!("2024-06-21"), date(45464.0, false));
        assert_eq!(json!("2024-06-21T14:30:00"), date(45464.6041666667, false));
        assert_eq!(
            json!("2024-06-21T14:30:00.500"),
            date(45464.60417245370, false)
        );
        assert_eq!(json!("14:30:00"), date(0.6041666667, false));
        assert_eq!(json!("2024-06-21"), date(44002.0, true));
        // Values outside of Excel's date range stay numbers.
        assert_eq!(json!(-1), date(-1.0, false));
        assert_eq!(json!(3000000), date(3_000_000.0, false));

        let duration =
            calamine::ExcelDateTime::new(1.5, calamine::ExcelDateTimeType::TimeDelta, false);
        assert_eq!(json!(1.5), datetime_to_json(&duration, None));
        assert_eq!(
            json!(1.5),
            datetime_to_json(&duration, Some(DateParts::Time))
        );
    }

    #[test]
    fn date_parts_are_found_in_number_formats() {
        use DateParts::{Date, DateTime, Time};

        for (format_code, expect) in [
            ("mm-dd-yy", Some(Date)),
            ("mmm-yy", Some(Date)),
            ("mmmm", Some(Date)),
            ("mm", Some(Date)),
            (r"yyyy\-mm\-dd;@", Some(Date)),
            (r"[$-409]mmmm\ d\,\ yyyy", Some(Date)),
            ("h:mm", Some(Time)),
            ("mm:ss", Some(Time)),
            ("mmss.0", Some(Time)),
            ("h:mm AM/PM", Some(Time)),
            (r"[$-F400]h:mm:ss\ AM/PM", Some(Time)),
            ("m/d/yy h:mm", Some(DateTime)),
            ("YYYY-MM-DD HH:MM:SS", Some(DateTime)),
            (r"[$-409]m/d/yy\ h:mm\ AM/PM;@", Some(DateTime)),
            ("mmm h:mm", Some(DateTime)),
            // Letters which are quoted, escaped, bracketed or in a later section don't count.
            (r#"d" hs""#, Some(Date)),
            (r"d\h_s*h", Some(Date)),
            ("[$-hs]d", Some(Date)),
            ("d;h", Some(Date)),
            // The code reported for built-in formats that calamine doesn't know.
            ("General", None),
            ("0.00", None),
        ] {
            assert_eq!(expect, date_parts(format_code), "{format_code}");
        }
    }

    #[test]
    fn sheets_are_selected_by_exact_name_in_workbook_order() {
        let available: Vec<String> = ["Weekly", "Weekly_Backup", "Monthly"]
            .map(String::from)
            .to_vec();

        assert_eq!(available, select_sheets(&available, &[]).unwrap());
        assert_eq!(
            vec!["Weekly", "Monthly"],
            select_sheets(&available, &["Monthly".to_string(), "Weekly".to_string()]).unwrap()
        );
        let err = select_sheets(&available, &["Week".to_string()]).unwrap_err();
        assert_eq!(
            "sheet 'Week' was not found in the workbook. Available sheets are: 'Weekly', 'Weekly_Backup', 'Monthly'",
            err.to_string()
        );
    }

    fn text(s: &str) -> Cell {
        Cell::Value(json!(s))
    }

    fn build(start: (u32, u32), headers: bool, cells: Vec<(u32, u32, Cell)>) -> (Vec<Value>, u64) {
        let mut rows = RowBuilder::new("Sheet 1".to_string(), start, headers);
        let mut docs = Vec::new();
        for (row, col, cell) in cells {
            docs.extend(rows.push(row, col, cell).unwrap());
        }
        docs.extend(rows.finish());
        (docs, rows.error_cells)
    }

    #[test]
    fn repeated_header_names_get_increasing_suffixes() {
        let mut columns = ColumnNames::new(0);
        for (col, name) in ["x", "x_2", "x", "x", "y", "x"].into_iter().enumerate() {
            columns.set(col as u32, name.to_string());
        }
        let names: Vec<String> = (0..6).map(|col| columns.get(col).to_string()).collect();
        assert_eq!(vec!["x", "x_2", "x_3", "x_4", "y", "x_5"], names);

        // Many repeats are named in linear time.
        let mut columns = ColumnNames::new(0);
        for col in 0..MAX_COLUMNS {
            columns.set(col, "x".to_string());
        }
        assert_eq!("x_16384", columns.get(MAX_COLUMNS - 1));
    }

    #[test]
    fn rows_are_built_with_header_names() {
        let (docs, error_cells) = build(
            (0, 0),
            true,
            vec![
                // Header row: a duplicate, a gap at C, a numeric header, a reserved name, and
                // a header that collides with a column letter.
                (0, 0, text("Market")),
                (0, 1, text("Market")),
                (0, 3, Cell::Value(json!(2026))),
                (0, 4, text("_meta")),
                (0, 5, text("C")),
                (1, 0, text("North")),
                (1, 1, text("00123")),
                (1, 2, Cell::Value(json!(true))),
                (1, 3, Cell::Error(calamine::CellErrorType::NA)),
                (1, 4, Cell::Empty),
                (1, 5, Cell::Value(json!(1.5))),
                (1, 7, text("beyond headers")),
                // A row of only empty cells is skipped.
                (2, 0, Cell::Empty),
                // A gap between rows is fine.
                (5, 4, text("reserved")),
            ],
        );
        assert_eq!(1, error_cells);
        insta::assert_json_snapshot!(docs, @r#"
        [
          {
            "2026": null,
            "C": 1.5,
            "C_2": true,
            "H": "beyond headers",
            "Market": "North",
            "Market_2": "00123",
            "_meta": {
              "row": 2,
              "sheet": "Sheet 1"
            }
          },
          {
            "_meta": {
              "row": 6,
              "sheet": "Sheet 1"
            },
            "_meta_2": "reserved"
          }
        ]
        "#);
    }

    #[test]
    fn rows_are_built_from_start_cell_without_headers() {
        let (docs, _) = build(
            (2, 1),
            false,
            vec![
                (0, 0, text("Title")),
                (2, 0, text("left of start")),
                (2, 1, Cell::Value(json!(1))),
                (2, 2, text("one")),
                (3, 1, Cell::Value(json!(2))),
            ],
        );
        assert_eq!(
            json!([
                {"_meta": {"sheet": "Sheet 1", "row": 3}, "B": 1, "C": "one"},
                {"_meta": {"sheet": "Sheet 1", "row": 4}, "B": 2},
            ]),
            json!(docs)
        );
    }

    #[test]
    fn header_row_is_first_non_empty_row_at_or_below_start() {
        let (docs, _) = build(
            (1, 0),
            true,
            vec![
                (0, 0, text("above start")),
                (3, 0, text("Name")),
                (4, 0, text("Ada")),
            ],
        );
        assert_eq!(
            json!([{"_meta": {"sheet": "Sheet 1", "row": 5}, "Name": "Ada"}]),
            json!(docs)
        );
    }

    #[test]
    fn cells_beyond_excel_limits_are_errors() {
        let mut rows = RowBuilder::new("Sheet 1".to_string(), (0, 0), true);
        let err = rows.push(0, MAX_COLUMNS, text("x")).unwrap_err();
        assert!(matches!(err, ExcelError::CellOutOfRange { .. }), "{err}");
    }

    #[test]
    fn rows_are_limited_to_one_cell_per_column() {
        let mut rows = RowBuilder::new("Sheet 1".to_string(), (0, 0), false);
        for col in 0..MAX_COLUMNS {
            rows.push(0, col, text("x")).unwrap();
        }
        // A repeated reference adds a cell without moving to another column.
        for _ in 0..MAX_COLUMNS {
            rows.push(1, 0, text("x")).unwrap();
        }
        let err = rows.push(1, 0, text("x")).unwrap_err();
        assert_eq!(
            "row 2 of sheet 'Sheet 1' has more than Excel's maximum of 16384 cells",
            err.to_string()
        );
    }

    #[test]
    fn row_text_is_limited() {
        let mut rows = RowBuilder::new("Sheet 1".to_string(), (0, 0), false);
        let cell = "a".repeat(MAX_CELL_CHARS);
        let full_cells = MAX_ROW_TEXT_BYTES / MAX_CELL_CHARS;
        for col in 0..full_cells as u32 {
            rows.push(0, col, text(&cell)).unwrap();
        }
        let err = rows.push(0, full_cells as u32, text(&cell)).unwrap_err();
        assert_eq!(
            "row 1 of sheet 'Sheet 1' holds more than 67108864 bytes of text",
            err.to_string()
        );

        // The budget is per row.
        let mut rows = RowBuilder::new("Sheet 1".to_string(), (0, 0), false);
        for row in 0..(full_cells as u32 + 1) {
            rows.push(row, 0, text(&cell)).unwrap();
        }
    }

    #[test]
    fn cell_text_is_limited_to_excels_maximum() {
        let mut rows = RowBuilder::new("Sheet 1".to_string(), (0, 0), false);
        // Two bytes per character, so this is longer than the limit in bytes but not characters.
        rows.push(0, 0, text(&"é".repeat(MAX_CELL_CHARS))).unwrap();

        let err = rows
            .push(0, 1, text(&"a".repeat(MAX_CELL_CHARS + 1)))
            .unwrap_err();
        assert_eq!(
            "cell at row 1, column 2 of sheet 'Sheet 1' is longer than Excel's maximum of 32767 characters",
            err.to_string()
        );
    }

    #[test]
    fn whole_read_parts_are_limited_and_streamed_parts_are_not() {
        let checks: Vec<String> = [
            ("xl/sharedstrings.xml", MAX_SHARED_STRINGS_BYTES),
            ("xl/sharedstrings.xml", MAX_SHARED_STRINGS_BYTES + 1),
            ("xl/sharedstrings.bin", MAX_SHARED_STRINGS_BYTES + 1),
            ("xl/styles.xml", MAX_WHOLE_PART_BYTES),
            ("xl/styles.xml", MAX_WHOLE_PART_BYTES + 1),
            ("xl/styles.bin", MAX_WHOLE_PART_BYTES + 1),
            ("xl/workbook.xml", MAX_WHOLE_PART_BYTES + 1),
            ("xl/theme/theme1.xml", MAX_WHOLE_PART_BYTES + 1),
            ("xl/_rels/workbook.xml.rels", MAX_WHOLE_PART_BYTES + 1),
            ("[content_types].xml", MAX_WHOLE_PART_BYTES + 1),
            ("xl/worksheets/sheet1.xml", u64::MAX),
            ("xl/pivotcache/pivotcacherecords1.xml", u64::MAX),
            ("xl/media/image1.png", u64::MAX),
        ]
        .into_iter()
        .map(|(name, size)| match check_part_size(name, None, size) {
            Ok(()) => format!("{name} {size}: ok"),
            Err(err) => err.to_string(),
        })
        .collect();
        insta::assert_debug_snapshot!(checks, @r#"
        [
            "xl/sharedstrings.xml 268435456: ok",
            "the workbook part 'xl/sharedstrings.xml' is 268435457 bytes uncompressed, which is larger than the 268435456 byte maximum",
            "the workbook part 'xl/sharedstrings.bin' is 268435457 bytes uncompressed, which is larger than the 268435456 byte maximum",
            "xl/styles.xml 67108864: ok",
            "the workbook part 'xl/styles.xml' is 67108865 bytes uncompressed, which is larger than the 67108864 byte maximum",
            "the workbook part 'xl/styles.bin' is 67108865 bytes uncompressed, which is larger than the 67108864 byte maximum",
            "the workbook part 'xl/workbook.xml' is 67108865 bytes uncompressed, which is larger than the 67108864 byte maximum",
            "the workbook part 'xl/theme/theme1.xml' is 67108865 bytes uncompressed, which is larger than the 67108864 byte maximum",
            "the workbook part 'xl/_rels/workbook.xml.rels' is 67108865 bytes uncompressed, which is larger than the 67108864 byte maximum",
            "the workbook part '[content_types].xml' is 67108865 bytes uncompressed, which is larger than the 67108864 byte maximum",
            "xl/worksheets/sheet1.xml 18446744073709551615: ok",
            "xl/pivotcache/pivotcacherecords1.xml 18446744073709551615: ok",
            "xl/media/image1.png 18446744073709551615: ok",
        ]
        "#);
    }

    #[test]
    fn renamed_workbook_part_is_limited() {
        let workbook = Some("xl/book.xml");
        check_part_size("xl/book.xml", workbook, MAX_WHOLE_PART_BYTES).unwrap();
        let err = check_part_size("xl/book.xml", workbook, MAX_WHOLE_PART_BYTES + 1).unwrap_err();
        assert!(matches!(err, ExcelError::PartTooLarge { .. }), "{err}");
    }

    #[test]
    fn workbook_part_is_found_through_package_relationships() {
        let rels = |target: &str| {
            format!(
                r#"<?xml version="1.0"?><Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">
                <Relationship Id="rId2" Type="http://schemas.openxmlformats.org/package/2006/relationships/metadata/core-properties" Target="docProps/core.xml"/>
                <Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="{target}"/>
                </Relationships>"#
            )
        };
        let part = |xml: String| office_document_part(xml.as_bytes()).unwrap();

        assert_eq!(
            Some("xl/workbook.xml".to_string()),
            part(rels("xl/workbook.xml"))
        );
        assert_eq!(Some("xl/book.xml".to_string()), part(rels("/XL\\Book.xml")));
        assert_eq!(None, part("<Relationships/>".to_string()));
    }

    /// Builds an in-memory zip of the given parts, in order.
    fn archive(parts: &[(&str, &[u8])]) -> zip::ZipArchive<io::Cursor<Vec<u8>>> {
        let mut writer = zip::ZipWriter::new(io::Cursor::new(Vec::new()));
        for (name, data) in parts {
            writer
                .start_file(*name, zip::write::SimpleFileOptions::default())
                .unwrap();
            io::Write::write_all(&mut writer, data).unwrap();
        }
        zip::ZipArchive::new(writer.finish().unwrap()).unwrap()
    }

    #[test]
    fn every_styles_part_is_scanned_under_any_separator() {
        let bomb = styles_xml("Calibri", MAX_CELL_FORMATS + 1);
        let decoy = styles_xml("Calibri", 3);

        for parts in [
            // The real styles part, followed by a small decoy elsewhere.
            vec![("xl/styles.xml", &bomb[..]), ("zz/styles.xml", &decoy[..])],
            // A backslash separator, which calamine accepts as `/`.
            vec![("xl\\styles.xml", &bomb[..])],
            // Different case, which calamine also accepts.
            vec![("XL/Styles.xml", &bomb[..])],
        ] {
            let err = check_whole_read_parts(&mut archive(&parts)).unwrap_err();
            assert!(
                matches!(err, ExcelError::StylesBeyondExcelLimits { .. }),
                "{parts:?}: {err}"
            );
        }
        check_whole_read_parts(&mut archive(&[("xl/styles.xml", &decoy[..])])).unwrap();
    }

    #[test]
    fn styles_with_mismatched_end_tags_are_scanned() {
        // calamine reads styles.xml without checking end tags, so the scan must too.
        let styles =
            br#"<styleSheet><cellXfs count="1"><xf numFmtId="0"></xff></cellXfs></styleSheet>"#;
        check_styles(&styles[..]).unwrap();
    }

    #[test]
    fn panics_while_opening_are_errors() {
        let err = open_with(|| -> Result<(), String> { panic!("short record") }).unwrap_err();
        assert_eq!(
            "failed to open Excel workbook: the workbook is malformed: short record",
            err.to_string()
        );
        let err =
            open_with(|| -> Result<(), String> { Err("missing part".to_string()) }).unwrap_err();
        assert_eq!(
            "failed to open Excel workbook: missing part",
            err.to_string()
        );
    }

    fn styles_xml(font_name: &str, cell_formats: usize) -> Vec<u8> {
        format!(
            r#"<styleSheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">
            <fonts count="1"><font><name val="{font_name}"/></font></fonts>
            <cellStyleXfs count="1"><xf numFmtId="0" fontId="0"/></cellStyleXfs>
            <cellXfs count="{cell_formats}">{}</cellXfs>
            </styleSheet>"#,
            r#"<xf numFmtId="14" fontId="0"><alignment horizontal="left"/></xf>"#
                .repeat(cell_formats)
        )
        .into_bytes()
    }

    #[test]
    fn styles_within_excel_limits_are_accepted() {
        check_styles(&styles_xml("Calibri", 3)[..]).unwrap();
        check_styles(&styles_xml(&"A".repeat(MAX_STYLE_ATTRIBUTE_BYTES), MAX_CELL_FORMATS)[..])
            .unwrap();
    }

    #[test]
    fn styles_beyond_excel_limits_are_errors() {
        let long_name =
            check_styles(&styles_xml(&"A".repeat(MAX_STYLE_ATTRIBUTE_BYTES + 1), 3)[..])
                .unwrap_err();
        let too_many = check_styles(&styles_xml("Calibri", MAX_CELL_FORMATS + 1)[..]).unwrap_err();

        insta::assert_snapshot!(format!("{long_name}\n{too_many}"), @r"
        the workbook's styles exceed Excel's own limits: an attribute value is 1025 bytes, more than 1024
        the workbook's styles exceed Excel's own limits: more than 65536 cell formats
        ");
    }

    #[test]
    fn reader_panic_is_an_error() {
        let (tx, rx) = mpsc::sync_channel(1);
        let handle = std::thread::spawn(move || {
            tx.send(Ok(json!({"row": 1}))).unwrap();
            panic!("calamine failed");
        });
        let rows = RowIter {
            rx,
            handle: Some(handle),
        };

        let rows: Vec<_> = rows.map(|row| row.map_err(|err| err.to_string())).collect();
        insta::assert_debug_snapshot!(rows, @r#"
        [
            Ok(
                Object {
                    "row": Number(1),
                },
            ),
            Err(
                "failed to parse content: the Excel reader thread panicked",
            ),
        ]
        "#);
    }
}
