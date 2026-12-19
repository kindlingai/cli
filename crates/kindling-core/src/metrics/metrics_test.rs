use super::*;
use kindling_testkit_proxy::metrics::voice_text;

#[test]
fn voice_parse_merges() {
    let cum = [1, 3, 3, 6, 6, 7, 7, 8, 8, 10, 12, 15];
    let v = parse_prometheus_voice(&voice_text(cum, 40, 2, 5));
    // Cells 3s..5s and 5s..+Inf merge: 15 - 10.
    assert_eq!(v.hist, Some([1, 2, 0, 3, 0, 1, 0, 1, 0, 2, 5]));
    assert_eq!(
        (v.asr_chunks, v.asr_misses, v.barge_ins),
        (Some(40), Some(2), Some(5))
    );

    for body in invalid_histograms(cum) {
        assert_eq!(parse_prometheus_voice(&body).hist, None, "{body}");
    }
    assert_eq!(
        parse_prometheus_voice("tessera:prompt_tokens_total 3\n"),
        VoiceReading::default()
    );
}

pub fn invalid_histograms(cum: [u64; 12]) -> [String; 2] {
    let full = voice_text(cum, 1, 0, 0);
    let missing: String = full
        .lines()
        .filter(|l| !l.contains("le=\"0.8\""))
        .collect::<Vec<_>>()
        .join("\n");
    let shrinking = voice_text([1, 3, 2, 6, 6, 7, 7, 8, 8, 10, 12, 15], 1, 0, 0);
    [missing, shrinking]
}
