use super::*;

#[test]
fn restart_delay_backoff() {
    let s = Duration::from_secs;
    assert_eq!(next_restart_delay(s(32), s(60)), s(2));
    let mut d = s(2);
    let mut seen = vec![];
    for _ in 0..3 {
        d = next_restart_delay(d, s(1));
        seen.push(d);
    }
    assert_eq!(seen, [s(4), s(8), s(16)]);
    assert_eq!(next_restart_delay(s(40), s(1)), s(60));
    assert_eq!(next_restart_delay(s(60), s(59)), s(60));
}

#[test]
fn own_pid_is_alive() {
    assert!(pid_alive(std::process::id()));
}
