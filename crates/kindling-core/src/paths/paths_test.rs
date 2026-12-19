use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};

static COUNTER: AtomicUsize = AtomicUsize::new(0);

fn temp_dir(name: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "kindling-paths-test-{name}-{}-{n}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

#[test]
fn swap_keeps_old() {
    let base = temp_dir("swap");
    for v in ["1", "2"] {
        fs::create_dir_all(base.join("versions").join(v)).unwrap();
        fs::write(base.join("versions").join(v).join("id"), v).unwrap();
    }
    let link = base.join("current");
    swap_dir_link(&link, &Path::new("versions").join("1")).unwrap();
    assert_eq!(fs::read_to_string(link.join("id")).unwrap(), "1");
    swap_dir_link(&link, &Path::new("versions").join("2")).unwrap();
    assert_eq!(fs::read_to_string(link.join("id")).unwrap(), "2");
    assert!(fs::read_link(&link).unwrap().ends_with("2"));
    assert!(base.join("versions/1/id").is_file());
    let _ = fs::remove_dir_all(&base);
}

#[cfg(unix)]
#[test]
fn unwritable_uses_user() {
    use std::os::unix::fs::PermissionsExt;
    let base = temp_dir("local-run");
    let user_dir = base.join("user");
    let system_dir = base.join("system");
    fs::create_dir_all(system_dir.join("recipes")).unwrap();
    fs::set_permissions(
        system_dir.join("recipes"),
        fs::Permissions::from_mode(0o555),
    )
    .unwrap();
    let read_only = !dir_writable(&system_dir.join("recipes"));

    let fallback = Paths::with_root(system_dir.clone(), InstallMode::System);
    let resolved = local_run_paths(fallback, InstallMode::User, user_dir.clone());
    // Root ignores mode bits, so require truly read-only caches.
    if read_only {
        assert_eq!(resolved.root(), user_dir.as_path());
        assert_eq!(resolved.install_mode(), InstallMode::User);
    }

    // Service user and explicit paths keep their dirs.
    let service = Paths::with_root(system_dir.clone(), InstallMode::System);
    assert_eq!(
        local_run_paths(service, InstallMode::System, user_dir.clone()).root(),
        system_dir.as_path()
    );
    let explicit = Paths::with_root(system_dir.clone(), InstallMode::User);
    assert_eq!(
        local_run_paths(explicit, InstallMode::User, user_dir.clone()).root(),
        system_dir.as_path()
    );

    fs::set_permissions(
        system_dir.join("recipes"),
        fs::Permissions::from_mode(0o755),
    )
    .unwrap();
    let shared = Paths::with_root(system_dir.clone(), InstallMode::System);
    assert_eq!(
        local_run_paths(shared, InstallMode::User, user_dir).root(),
        system_dir.as_path()
    );
    let _ = fs::remove_dir_all(&base);
}

#[test]
fn portless_falls_back() {
    let base = temp_dir("fallback");
    let user_dir = base.join("user");
    let system_dir = base.join("system");
    fs::create_dir_all(&user_dir).unwrap();
    fs::create_dir_all(&system_dir).unwrap();
    fs::write(system_dir.join("port"), "8080\n").unwrap();

    let resolved = resolve_client_paths(
        None,
        user_dir.clone(),
        system_dir.clone(),
        InstallMode::User,
    );
    assert_eq!(resolved.root(), system_dir.as_path());
    assert_eq!(resolved.install_mode(), InstallMode::System);

    // Once user port file exists, user state dir takes precedence.
    fs::write(user_dir.join("port"), "8081\n").unwrap();
    let resolved_user = resolve_client_paths(
        None,
        user_dir.clone(),
        system_dir.clone(),
        InstallMode::User,
    );
    assert_eq!(resolved_user.root(), user_dir.as_path());
    assert_eq!(resolved_user.install_mode(), InstallMode::User);

    // Explicit --state-dir always overrides both user and system dirs.
    let custom_dir = base.join("custom");
    let resolved_override = resolve_client_paths(
        Some(custom_dir.clone()),
        user_dir,
        system_dir,
        InstallMode::User,
    );
    assert_eq!(resolved_override.root(), custom_dir.as_path());
    assert_eq!(resolved_override.install_mode(), InstallMode::User);

    let _ = fs::remove_dir_all(&base);
}

#[test]
fn log_fallback() {
    let base = temp_dir("daemon-log-fallback");
    let user_dir = base.join("user");
    let system_dir = base.join("system");
    fs::create_dir_all(&user_dir).unwrap();
    fs::create_dir_all(&system_dir).unwrap();
    fs::write(system_dir.join("daemon.log"), "started\n").unwrap();

    let resolved = resolve_client_paths(None, user_dir, system_dir.clone(), InstallMode::User);
    assert_eq!(resolved.root(), system_dir.as_path());
    assert_eq!(resolved.install_mode(), InstallMode::System);

    let _ = fs::remove_dir_all(&base);
}

#[test]
fn portless_stays_user() {
    let base = temp_dir("neither");
    let user_dir = base.join("user");
    let system_dir = base.join("system");
    fs::create_dir_all(&user_dir).unwrap();
    fs::create_dir_all(&system_dir).unwrap();

    let resolved = resolve_client_paths(None, user_dir.clone(), system_dir, InstallMode::User);
    assert_eq!(resolved.root(), user_dir.as_path());
    assert_eq!(resolved.install_mode(), InstallMode::User);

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
    use std::os::unix::fs::PermissionsExt;
    let dir = temp_dir("token-problem");
    let token = dir.join("token");
    let me = nix::unistd::geteuid().as_raw();
    assert_eq!(token_problem_at(&token, me, me), None, "missing token");

    fs::write(&token, "kdm_token\n").unwrap();
    fs::set_permissions(&token, fs::Permissions::from_mode(0o600)).unwrap();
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

    fs::set_permissions(&token, fs::Permissions::from_mode(0o000)).unwrap();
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
fn client_recipes_dir_leaves_a_read_only_state_dir() {
    use std::os::unix::fs::PermissionsExt;
    let root = temp_dir("client-recipes");
    let paths = Paths::with_root(root.clone(), InstallMode::System);
    assert_eq!(paths.client_recipes_dir(), root.join("recipes"));
    fs::set_permissions(root.join("recipes"), fs::Permissions::from_mode(0o555)).unwrap();
    // Root writes anywhere, so only check the fallback when the dir really is read-only.
    if !dir_writable(&root.join("recipes")) {
        assert_ne!(paths.client_recipes_dir(), root.join("recipes"));
    }
    fs::set_permissions(root.join("recipes"), fs::Permissions::from_mode(0o755)).unwrap();
    let _ = fs::remove_dir_all(&root);
}
