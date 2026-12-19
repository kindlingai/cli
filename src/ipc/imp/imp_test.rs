use super::*;

#[test]
fn rejects_unrelated_pipe_owner() {
    use windows_sys::Win32::Security::{CreateWellKnownSid, SID, WinWorldSid};

    let mut sid = SID::default();
    let owner = (&raw mut sid).cast();
    // SAFETY: the one-subauthority Everyone SID fits in SID.
    unsafe {
        let mut size = size_of::<SID>() as u32;
        assert_ne!(
            CreateWellKnownSid(WinWorldSid, null_mut(), owner, &mut size),
            0
        );
        let err = check_owner(owner, Path::new("control.sock")).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
    }
}
