//! Text subtitle discovery and bounded UTF-8 conversion for browser players.
const MAX_BYTES: u64 = 2 * 1024 * 1024;

pub fn format(name: &str) -> Option<&'static str> {
    let extension = name.rsplit_once('.')?.1;
    if extension.eq_ignore_ascii_case("srt") { Some("srt") }
    else if extension.eq_ignore_ascii_case("vtt") { Some("vtt") }
    else if extension.eq_ignore_ascii_case("ass") { Some("ass") }
    else if extension.eq_ignore_ascii_case("ssa") { Some("ssa") }
    else { None }
}

pub fn within_limit(length: u64) -> bool { length > 0 && length <= MAX_BYTES }

fn timestamp(value: &str) -> Option<String> {
    let (clock, fraction) = value.split_once([',', '.'])?;
    if fraction.len() != 3 || !fraction.bytes().all(|b| b.is_ascii_digit()) { return None; }
    let parts: Vec<_> = clock.split(':').collect();
    if !(parts.len() == 2 || parts.len() == 3) { return None; }
    if parts.iter().any(|p| p.len() < 2 || !p.bytes().all(|b| b.is_ascii_digit())) { return None; }
    let minutes = parts[parts.len() - 2];
    let seconds = parts[parts.len() - 1];
    if minutes.len() != 2 || seconds.len() != 2
        || minutes.parse::<u8>().ok()? >= 60 || seconds.parse::<u8>().ok()? >= 60 { return None; }
    Some(format!("{clock}.{fraction}"))
}

/// Convert UTF-8 SRT or validate UTF-8 WebVTT. ASS/SSA require a renderer.
pub fn to_vtt(kind: &str, bytes: &[u8]) -> Result<String, &'static str> {
    if !within_limit(bytes.len() as u64) { return Err("subtitle size exceeds limit or is empty"); }
    let text = std::str::from_utf8(bytes).map_err(|_| "subtitle must be UTF-8")?
        .trim_start_matches('\u{feff}').replace("\r\n", "\n").replace('\r', "\n");
    if text.contains('\0') { return Err("invalid subtitle text"); }
    match kind {
        "vtt" if text == "WEBVTT" || text.starts_with("WEBVTT\n") || text.starts_with("WEBVTT ") => Ok(text),
        "srt" => {
            let mut output = String::from("WEBVTT\n\n");
            let mut cues = 0usize;
            for line in text.lines() {
                if let Some((start, end)) = line.split_once("-->") {
                    let start = timestamp(start.trim()).ok_or("invalid SRT start time")?;
                    let end = end.trim();
                    let split = end.find(char::is_whitespace).unwrap_or(end.len());
                    let time = timestamp(&end[..split]).ok_or("invalid SRT end time")?;
                    output.push_str(&format!("{start} --> {time}{}", &end[split..]));
                    cues += 1;
                } else { output.push_str(line); }
                output.push('\n');
            }
            if cues == 0 { return Err("no SRT cue timings"); }
            Ok(output)
        }
        _ => Err("unsupported subtitle format"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn converts_srt_timing_without_changing_text() {
        let v = to_vtt("srt", "\u{feff}1\r\n00:00:01,000 --> 00:00:02,500\r\nHello, world\r\n".as_bytes()).unwrap();
        assert!(v.starts_with("WEBVTT\n\n"));
        assert!(v.contains("00:00:01.000 --> 00:00:02.500"));
        assert!(v.contains("Hello, world"));
    }
    #[test]
    fn rejects_invalid_and_unsupported_input() {
        assert!(to_vtt("srt", b"no timings").is_err());
        assert!(to_vtt("srt", b"00:99:00,000 --> 00:01:00,000").is_err());
        assert!(to_vtt("srt", &[0xff]).is_err());
        assert!(to_vtt("ass", b"test").is_err());
        assert!(to_vtt("vtt", b"bad").is_err());
        assert!(!within_limit(MAX_BYTES + 1));
        assert_eq!(format("subs/English.SRT"), Some("srt"));
    }
}
