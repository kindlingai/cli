use super::*;

#[test]
fn relative_names_scoped() {
    let cwd = std::env::current_dir().unwrap().canonicalize().unwrap();
    let relative = control_path(Path::new("control.sock")).unwrap();
    assert_eq!(pipe_name(&relative), pipe_name(&cwd.join("control.sock")));
    let other = control_path(Path::new("../control.sock")).unwrap();
    assert_ne!(pipe_name(&relative), pipe_name(&other));
}

#[test]
fn name_ignores_case() {
    let a = pipe_name(Path::new(
        r"C:\Users\Me\AppData\Local\Kindling\control.sock",
    ));
    let b = pipe_name(Path::new(
        r"c:\users\me\appdata\local\kindling\CONTROL.SOCK",
    ));
    assert_eq!(a, b);
    assert!(a.starts_with(r"\\.\pipe\kindling-"));
    assert_eq!(a.len(), r"\\.\pipe\kindling-".len() + 16);
    assert_ne!(
        a,
        pipe_name(Path::new(r"C:\ProgramData\Kindling\control.sock"))
    );
}
