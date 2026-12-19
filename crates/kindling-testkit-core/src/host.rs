use kindling_testkit::temp_state_dir;
use std::fs;
use std::path::PathBuf;

#[cfg(unix)]
pub fn write_engine(bin: &std::path::Path, body: &str) {
    fs::write(
        bin,
        format!("#!/bin/sh\n[ \"$1\" = --cli-json ] || exit 2\n{body}\n"),
    )
    .unwrap();
    kindling_core::paths::set_mode(bin, 0o700).unwrap();
}

pub const LOADER_CASES: &[(&str, i32, bool)] = &[
    (r#"{"env":["MODEL_LOADER_LOCAL_TOKEN"]}"#, 0, false),
    (r#"{"env":["MODEL_LOADER_LOCAL_OWNER"]}"#, 1, false),
    (
        r#"{"env":["MODEL_LOADER_LOCAL_TOKEN","MODEL_LOADER_LOCAL_OWNER"]}"#,
        0,
        true,
    ),
];
pub const ROUTES: &str = r#"echo '{"schema":1,"routes":[{"method":"POST","path":"/v1/brand-new","workload":"novel","generation":false}]}'"#;
pub const GPU_VARS: &[&str] = &[
    "CUDA_VISIBLE_DEVICES",
    "NVIDIA_VISIBLE_DEVICES",
    "NVIDIA_DRIVER_CAPABILITIES",
    "ROCR_VISIBLE_DEVICES",
    "HIP_VISIBLE_DEVICES",
    "HSA_OVERRIDE_GFX_VERSION",
];
pub fn environment(
    cmd: &std::process::Command,
) -> std::collections::BTreeMap<String, std::ffi::OsString> {
    cmd.get_envs()
        .filter_map(|(k, v)| Some((k.to_str()?.to_owned(), v?.to_owned())))
        .collect()
}
pub struct Devices {
    pub dev: PathBuf,
    pub sys: PathBuf,
    pub smi: PathBuf,
    root: PathBuf,
}
impl Devices {
    pub fn new(os: &str) -> Self {
        let root = temp_state_dir(os);
        let dev = root.join("dev");
        let sys = root.join("sys");
        let smi = root.join("nvidia-smi");

        if os == "linux" {
            fs::create_dir_all(dev.join("dri")).unwrap();
            fs::create_dir_all(&sys).unwrap();
        }
        Self {
            root,
            dev,
            sys,
            smi,
        }
    }
    pub fn render(&self, node: &str, vendor: &str) {
        fs::write(self.dev.join("dri").join(node), b"").unwrap();
        let device = self.sys.join(node).join("device");
        fs::create_dir_all(&device).unwrap();
        fs::write(device.join("vendor"), vendor).unwrap();
    }
}
impl Drop for Devices {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}
pub const IOREG: &str = r#"
          "PerformanceStatistics" = {"Device Utilization %"=7,"Renderer Utilization %"=2}
          "PerformanceStatistics" = {"Device Utilization %" = 23, "Tiler Utilization %"=1}
        "#;
pub const XPU_DUMP: &str = "\
IGSC warning on /dev/mei0
Timestamp, DeviceId, GPU Utilization (%)
14:23:01.123, 0, 14.60
";
pub const XPU_STATS: &str = r#"
Permission denied on /dev/mei0
{
  "device_id": 0,
  "device_level": [
    {"metrics_type": "XPUM_STATS_GPU_UTILIZATION", "value": "N/A"},
    {"metrics_type": "XPUM_STATS_ENGINE_GROUP_COMPUTE_ALL_UTILIZATION", "value": 9.4}
  ]
}
"#;

pub fn smi_files() -> (PathBuf, String, String) {
    let dir = temp_state_dir("smi");
    let missing = dir.join("missing-smi");
    let local_bin = dir.join("nvidia-smi");
    fs::write(&local_bin, b"#!/bin/sh\n").unwrap();
    let missing_s = missing.to_string_lossy().into_owned();
    let local_s = local_bin.to_string_lossy().into_owned();

    (dir, missing_s, local_s)
}
#[cfg(unix)]
pub fn smi_unavailable() -> (PathBuf, String) {
    use std::os::unix::fs::PermissionsExt;
    let dir = temp_state_dir("smi-na");
    let smi = dir.join("nvidia-smi");
    // GB10-style: utilization N/A, one foreign compute app.
    fs::write(
        &smi,
        "#!/bin/sh\ncase \"$1\" in --query-gpu=*) echo '[N/A]';; *) echo 4242;; esac\n",
    )
    .unwrap();
    fs::set_permissions(&smi, fs::Permissions::from_mode(0o755)).unwrap();
    let smi = smi.to_string_lossy().into_owned();

    (dir, smi)
}
pub fn rocm_cards() -> PathBuf {
    let dir = temp_state_dir("rocm");
    for (card, usage) in [("card0", "8\n"), ("card1", "37\n"), ("card0-DP-1", "99\n")] {
        let device = dir.join(card).join("device");
        fs::create_dir_all(&device).unwrap();
        fs::write(device.join("gpu_busy_percent"), usage).unwrap();
    }
    dir
}
