/// Merge `overlay` into `base`:
///
/// - Two objects merge by property. Properties of only one side are kept.
/// - Two arrays merge by position. The longer array's remaining items are kept.
/// - Otherwise `overlay` replaces `base`. A null is a value like any other.
///
/// Every implementation is tested against `crates/overlay/testdata/merge.json`.
pub fn merge(base: &mut serde_json::Value, overlay: serde_json::Value) {
    match (base, overlay) {
        (serde_json::Value::Object(base), serde_json::Value::Object(overlay)) => {
            for (property, value) in overlay {
                match base.get_mut(&property) {
                    Some(existing) => merge(existing, value),
                    None => _ = base.insert(property, value),
                }
            }
        }
        (serde_json::Value::Array(base), serde_json::Value::Array(overlay)) => {
            for (index, value) in overlay.into_iter().enumerate() {
                match base.get_mut(index) {
                    Some(existing) => merge(existing, value),
                    None => base.push(value),
                }
            }
        }
        (base, overlay) => *base = overlay,
    }
}
