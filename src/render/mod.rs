pub mod json;
pub mod stream;
pub mod tui;

use crate::events::NodeInfoMap;
use crate::ygg::Coords;

/// Additional nodeinfo fields in stable key order. The three named fields
/// already have a compact summary on the source/hop row itself.
pub fn nodeinfo_extras(info: &NodeInfoMap) -> Vec<String> {
    info.iter()
        .filter(|(key, _)| !matches!(key.as_str(), "buildname" | "buildversion" | "hostname"))
        .map(|(key, value)| {
            let value = match value {
                serde_json::Value::String(s) => s.clone(),
                _ => value.to_string(),
            };
            format!("{key} = {value}")
        })
        .collect()
}

pub fn fmt_coords(c: &Coords) -> String {
    if c.is_empty() {
        "[] (root)".to_string()
    } else {
        format!("[{}]", c.iter().map(|p| p.to_string()).collect::<Vec<_>>().join(","))
    }
}

/// Build the distance/rtt cell: rtt right-aligned in 7 columns, with
/// "jump " overlaid onto its leading blank space for shortcut hops. When
/// the rtt text is too wide to leave 5 blanks, the cell simply grows.
pub fn jump_rtt_cell(is_jump: bool, rtt_s: &str) -> (String, String) {
    let cell = format!("{rtt_s:>7}");
    if !is_jump {
        return (String::new(), cell);
    }
    let lead = cell.len() - cell.trim_start().len();
    let take = lead.min(5);
    ("jump ".to_string(), cell[take..].to_string())
}

pub fn fmt_dur(d: std::time::Duration) -> String {
    let ms = d.as_millis();
    if ms < 1000 {
        format!("{ms}ms")
    } else {
        format!("{:.1}s", d.as_secs_f64())
    }
}

#[cfg(test)]
mod tests {
    use super::nodeinfo_extras;
    use crate::events::NodeInfoMap;
    use serde_json::json;

    #[test]
    fn formats_only_additional_nodeinfo_in_key_order() {
        let info: NodeInfoMap = [
            ("hostname", json!("edge.example.net")),
            ("z_location", json!("Yerevan")),
            ("active", json!(true)),
            ("metadata", json!({ "rack": 3 })),
        ]
        .into_iter()
        .map(|(key, value)| (key.to_string(), value))
        .collect();

        assert_eq!(
            nodeinfo_extras(&info),
            vec![
                "active = true",
                "metadata = {\"rack\":3}",
                "z_location = Yerevan"
            ]
        );
    }
}
