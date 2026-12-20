#!/bin/sh
# Prints "<label> <path>" for each path on stdin that needs a human
# review. The label names the kind of change: rules and checkers, CI,
# hooks and scripts, test fixtures, the CLI surface, release keys, the
# toolchain, or markdown.
while IFS= read -r path; do
    case "$path" in
    stickler/* | lint.toml | clippy.toml | */clippy.toml | rustfmt.toml | \
        */rustfmt.toml | *allow.toml) label=changes-lint-rules ;;
    .github/* | .githooks/* | .cargo/* | .config/* | tools/* | scripts/*) label=changes-ci ;;
    */recipe_vectors/*) label=changes-fixtures ;;
    crates/kindling-app/cli.json) label=changes-cli-surface ;;
    *.pub) label=changes-release-keys ;;
    rust-toolchain*) label=changes-toolchain ;;
    *.md) label=changes-docs ;;
    *) continue ;;
    esac
    echo "$label $path"
done
