use schemars::JsonSchema;
use serde::{Deserialize, Deserializer, Serialize};

/// Configuration for parsing Excel workbooks (.xlsx, .xlsm, .xlsb, .xls) into JSON.
///
/// Each row of each selected sheet becomes a document. Properties are named after the header
/// row, and `_meta/sheet` and `_meta/row` record where the row came from. Cells are typed from
/// the type Excel stored for them: numbers, strings, booleans and dates. Formula cells hold the
/// value Excel last saved.
#[derive(Debug, Clone, PartialEq, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
#[schemars(title = "Excel")]
pub struct ExcelConfig {
    /// Exact names of the sheets to parse. If empty, every worksheet is parsed.
    /// A name that doesn't exist in a workbook is an error.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[schemars(title = "Sheets")]
    pub sheets: Vec<String>,

    /// The top-left cell of the data, such as `B3`, which is applied to every sheet. Rows above
    /// it and columns to its left are ignored. The header row is the first non-empty row at or
    /// below it. Defaults to `A1`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(title = "Start Cell", example = &"B3")]
    pub start_cell: Option<String>,

    /// Whether the first row holds column names. If false, every row is data and properties
    /// are named by column letter (`A`, `B`, ...). Defaults to true.
    #[serde(
        default = "default_header_row",
        skip_serializing_if = "is_default_header_row"
    )]
    #[schemars(title = "Header Row", extend("default" = true))]
    pub header_row: bool,
}

fn default_header_row() -> bool {
    true
}

fn is_default_header_row(header_row: &bool) -> bool {
    *header_row
}

impl Default for ExcelConfig {
    fn default() -> Self {
        ExcelConfig {
            sheets: Vec::new(),
            start_cell: None,
            header_row: default_header_row(),
        }
    }
}

/// Like the XML configuration, the Excel configuration may be omitted entirely, since all of
/// its fields are optional. `Format` is an adjacently tagged enum, which would otherwise require
/// a `config` property to be present. Deserializing through an `Option` allows both a missing
/// and a `null` config to resolve to the default.
impl<'de> Deserialize<'de> for ExcelConfig {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Fields {
            #[serde(default)]
            sheets: Vec<String>,
            #[serde(default)]
            start_cell: Option<String>,
            #[serde(default = "default_header_row")]
            header_row: bool,
        }

        Ok(Option::<Fields>::deserialize(deserializer)?
            .map(|fields| ExcelConfig {
                sheets: fields.sheets,
                start_cell: fields.start_cell,
                header_row: fields.header_row,
            })
            .unwrap_or_default())
    }
}
