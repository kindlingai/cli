use super::*;
use InstallMode::{System, User};
use kindling_testkit::temp_state_dir as temp_dir;

#[test]
fn swap_keeps_old() {
    let base = temp_dir("swap");

    let link = base.join("current");
    for v in ["1", "2"] {
        let version = Path::new("versions").join(v);
        fs::create_dir_all(base.join(&version)).unwrap();
        fs::write(base.join(&version).join("id"), v).unwrap();
    }
    for v in ["1", "2"] {
        swap_dir_link(&link, &Path::new("versions").join(v)).unwrap();
        assert_eq!(fs::read_to_string(link.join("id")).unwrap(), v);
    }
    assert!(fs::read_link(&link).unwrap().ends_with("2"));
    assert!(base.join("versions/1/id").is_file());
    let _ = fs::remove_dir_all(&base);
}

#[cfg(unix)]
#[test]
fn unwritable_uses_user() {
    let base = temp_dir("local-run");
    let user_dir = base.join("user");
    let system_dir = base.join("system");

    let recipes = system_dir.join("recipes");
    fs::create_dir_all(&recipes).unwrap();
    let resolve = |mode, detected| {
        let paths = Paths::with_root(system_dir.clone(), mode);
        local_run_paths(paths, detected, Some(user_dir.clone())).unwrap()
    };
    set_mode(&recipes, 0o555).unwrap();
    let read_only = !dir_writable(&recipes);
    let resolved = resolve(System, User);
    if read_only {
        assert_eq!(resolved.root(), user_dir);
        assert_eq!(resolved.install_mode(), User);
        // Explicit read-only --state-dir also falls back to user cache.
        assert_eq!(resolve(User, User).root(), user_dir);
        // Unwritable user dir falls back to writable user temp dir.
        fs::create_dir_all(user_dir.join("recipes")).unwrap();
        set_mode(&user_dir, 0o555).unwrap();
        let temp_fallback = resolve(User, User);
        assert_ne!(temp_fallback.root(), system_dir);
        assert_ne!(temp_fallback.root(), user_dir);
        assert!(dir_writable(temp_fallback.root()));
        set_mode(&user_dir, 0o755).unwrap();
    }
    assert_eq!(resolve(System, System).root(), system_dir);
    set_mode(&recipes, 0o755).unwrap();
    assert_eq!(resolve(System, User).root(), system_dir);
    assert_eq!(resolve(User, User).root(), system_dir);
    // Read-only system root falls back even if recipes is writable.
    set_mode(&system_dir, 0o555).unwrap();
    if !dir_writable(&system_dir) {
        assert_eq!(resolve(System, User).root(), user_dir);
        assert_eq!(resolve(User, User).root(), user_dir);
    }
    set_mode(&system_dir, 0o755).unwrap();
    let _ = fs::remove_dir_all(&base);
}

#[test]
fn portless_falls_back() {
    let base = temp_dir("fallback");
    let user_dir = base.join("user");
    let system_dir = base.join("system");
    fs::create_dir_all(&user_dir).unwrap();
    fs::create_dir_all(&system_dir).unwrap();

    let check = |custom, expected: &Path, mode| {
        let resolved = resolve_client_paths(custom, user_dir.clone(), system_dir.clone(), User);
        assert_eq!(resolved.root(), expected);
        assert_eq!(resolved.install_mode(), mode);
    };
    check(None, &user_dir, User);
    let log = system_dir.join("daemon.log");
    fs::write(&log, "started\n").unwrap();
    check(None, &system_dir, System);
    fs::remove_file(log).unwrap();
    fs::write(system_dir.join("port"), "8080\n").unwrap();
    check(None, &system_dir, System);
    fs::write(user_dir.join("port"), "8081\n").unwrap();
    check(None, &user_dir, User);
    let custom = base.join("custom");
    check(Some(custom.clone()), &custom, User);
    let _ = fs::remove_dir_all(&base);
}

#[cfg(unix)]
#[test]
fn chowns_service_only() {
    let svc = Some((300, 301));
    assert_eq!(handoff_owner(0, 300, svc), Some((300, 301)));
    // No handoff: non-root, root-owned dir, or other owner.
    assert_eq!(handoff_owner(1000, 300, svc), None);
    assert_eq!(handoff_owner(0, 0, svc), None);
    assert_eq!(handoff_owner(0, 1000, svc), None);
    assert_eq!(handoff_owner(0, 300, None), None);
}

#[cfg(unix)]
#[test]
fn keeps_caller_ownership() {
    use std::os::unix::fs::MetadataExt;
    let dir = temp_dir("owner");
    let target = dir.join("token");
    write_atomic(&target, b"secret\n", true).unwrap();
    let meta = fs::metadata(&target).unwrap();
    assert_eq!(meta.uid(), nix::unistd::geteuid().as_raw());
    assert_eq!(meta.mode() & 0o777, 0o600);
    let _ = fs::remove_dir_all(&dir);
}

#[cfg(unix)]
#[test]
fn flags_bad_owner() {
    let dir = temp_dir("token-problem");
    let token = dir.join("token");
    let me = nix::unistd::geteuid().as_raw();
    assert_eq!(token_problem_at(&token, me, me), None, "missing token");

    fs::write(&token, "kdm_token\n").unwrap();
    set_mode(&token, 0o600).unwrap();
    assert_eq!(token_problem_at(&token, me, me), None);
    assert_eq!(
        token_problem_at(&token, me, me + 1),
        Some(TokenProblem::WrongOwner {
            owner_uid: me,
            expected_uid: me + 1
        })
    );
    // Mode bits deny unprivileged callers, which is healthy.
    assert_eq!(token_problem_at(&token, me + 1, me), None);

    set_mode(&token, 0o000).unwrap();
    if fs::File::open(&token).is_err() {
        // Root bypasses mode bits, so only unprivileged users run this.
        assert_eq!(
            token_problem_at(&token, me, me),
            Some(TokenProblem::Unreadable)
        );
    }
    let _ = fs::remove_dir_all(&dir);
}

#[cfg(unix)]
#[test]
fn recipes_skip_readonly_state() {
    let root = temp_dir("client-recipes");
    let paths = Paths::with_root(root.clone(), InstallMode::System);
    assert_eq!(paths.client_recipes_dir(), root.join("recipes"));
    set_mode(&root.join("recipes"), 0o555).unwrap();
    // Root writes anywhere. Test fallback only for truly read-only directories.
    if !dir_writable(&root.join("recipes")) {
        assert_ne!(paths.client_recipes_dir(), root.join("recipes"));
    }
    set_mode(&root.join("recipes"), 0o755).unwrap();
    let _ = fs::remove_dir_all(&root);
}

#[cfg(unix)]
#[test]
fn fallback_rejects_unsafe() {
    use std::os::unix::fs::{PermissionsExt, symlink};
    let root = temp_dir("fallback-safe");
    let uid = nix::unistd::geteuid().as_raw();
    let preferred = root.join(format!("kindling-local-{uid}"));
    let outside = root.join("outside");
    fs::create_dir_all(&outside).unwrap();
    symlink(&outside, &preferred).unwrap();
    let picked = fallback_run_in(&root).unwrap();
    assert_ne!(picked, preferred);
    assert_eq!(
        fs::symlink_metadata(&picked).unwrap().permissions().mode() & 0o777,
        0o700
    );
    let _ = fs::remove_dir_all(&picked);
    fs::remove_file(&preferred).unwrap();

    fs::create_dir(&preferred).unwrap();
    set_mode(&preferred, 0o755).unwrap();
    let picked2 = fallback_run_in(&root).unwrap();
    assert_ne!(picked2, preferred);
    assert_eq!(
        fs::symlink_metadata(&picked2).unwrap().permissions().mode() & 0o777,
        0o700
    );
    let unwritable = root.join("not-a-dir");
    fs::write(&unwritable, "x").unwrap();
    assert!(fallback_run_in(&unwritable).is_err());
    let _ = fs::remove_dir_all(&root);
}

#[cfg(unix)]
#[test]
fn tracks_missing_dirs() {
    let root = temp_dir("dir-chain");
    let nested = root.join("components").join("realmark").join("1.0.3");
    let (anchor, missing) = missing_dir_chain(&nested);
    assert_eq!(anchor.as_deref(), Some(root.as_path()));
    assert_eq!(
        missing,
        vec![
            root.join("components"),
            root.join("components").join("realmark"),
            nested.clone(),
        ]
    );
    ensure_service_dir(&nested).unwrap();
    assert!(nested.is_dir());
    let (anchor2, missing2) = missing_dir_chain(&nested);
    assert_eq!(anchor2.as_deref(), Some(nested.as_path()));
    assert!(missing2.is_empty());
    let _ = fs::remove_dir_all(&root);
}
