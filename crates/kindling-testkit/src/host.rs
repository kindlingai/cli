#[cfg(unix)]
pub fn write_engine(bin: &std::path::Path, body: &str) {
    std::fs::write(
        bin,
        format!("#!/bin/sh\n[ \"$1\" = --cli-json ] || exit 2\n{body}\n"),
    )
    .unwrap();
    kindling_local::paths::set_mode(bin, 0o700).unwrap();
}

pub const ROUTES: &str = r#"echo '{"schema":1,"routes":[{"method":"POST","path":"/v1/brand-new","workload":"novel","generation":false}]}'"#;

pub fn environment(
    cmd: &std::process::Command,
) -> std::collections::BTreeMap<String, std::ffi::OsString> {
    cmd.get_envs()
        .filter_map(|(k, v)| Some((k.to_str()?.to_owned(), v?.to_owned())))
        .collect()
}
