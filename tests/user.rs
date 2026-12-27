//! `velocior user NAME` from outside: it prints a line that the server can use, and never the password.
use std::{
    fs::File,
    io::{Read, Write},
    os::fd::{FromRawFd, OwnedFd},
    process::{Command, Output, Stdio},
    ptr::null_mut,
};
use velocior::front::{scram::Mechanism, users::Users};

const PASSWORD: &str = "Öl & Essig: 12, = #";

fn command(args: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_velocior"));
    command.arg("user").args(args).stdout(Stdio::piped()).stderr(Stdio::piped());
    command
}

fn run(args: &[&str], input: &[u8]) -> Output {
    let mut child = command(args).stdin(Stdio::piped()).spawn().unwrap();
    // If it refuses the arguments, it does not wait for this.
    let _ = child.stdin.take().unwrap().write_all(input);
    child.wait_with_output().unwrap()
}

fn check(line: &[u8], name: &str, mechanism: Mechanism) {
    let users = Users::read(line, &[1; 32]).map_err(|e| e.to_string()).unwrap();
    let user = users.look_up(mechanism, name);
    assert!(user.known && user.keys.fit(PASSWORD.as_bytes()) && !user.keys.fit(b"Essig"));
    assert_eq!((user.keys.iterations.get(), user.keys.salt.len()), (8192, 16));
}

fn refused(out: Output) {
    let why = String::from_utf8(out.stderr).unwrap();
    assert!(out.status.code() == Some(2) && out.stdout.is_empty() && why.starts_with("velocior: "), "{why}");
    assert!(!why.contains("Essig"), "{why}");
}

#[test]
fn it_prints_a_line_for_the_file_of_users() {
    for (args, name, mechanism) in [
        (&["ann"][..], "ann", Mechanism::Sha256),
        (&["a:b", "--mechanism", "SCRAM-SHA-512"], "a:b", Mechanism::Sha512),
        (&["--mechanism", "SCRAM-SHA-256", "Jürgen"], "Jürgen", Mechanism::Sha256),
    ] {
        for end in ["", "\n", "\r\n", "\nanother line\n"] {
            let out = run(args, format!("{PASSWORD}{end}").as_bytes());
            assert!(out.status.success() && out.stderr.is_empty());
            let line = String::from_utf8(out.stdout).unwrap();
            assert!(line.starts_with(&format!("{name}:{}:8192:", mechanism.name())), "{line}");
            assert!(line.ends_with('\n') && line.lines().count() == 1);
            check(line.as_bytes(), name, mechanism);
        }
    }
}

#[test]
fn it_refuses_without_repeating_the_password() {
    for args in [
        &["ann", PASSWORD][..],
        &["ann", "--password", PASSWORD],
        &["ann", &format!("--password={PASSWORD}")],
        &["ann", "--mechanism", PASSWORD],
        &["ann", "--mechanism"],
        &["ann", "--mechanism", "PLAIN"],
        &[],
        &[""],
        &["#ann"],
        &["ann\nbob"],
    ] {
        refused(run(args, format!("{PASSWORD}\n").as_bytes()));
    }
    for nothing in [&b""[..], b"\n", b"\r\n", b"Essig\xff\n"] {
        refused(run(&["ann"], nothing));
    }
}

#[test]
fn a_terminal_does_not_show_the_password() {
    for (again, same) in [(PASSWORD, true), ("Essig", false)] {
        let (mut here, mut there) = (0, 0);
        // SAFETY: it opens two files that nobody else has, and needs no name, settings or size.
        let (mut here, there) = unsafe {
            assert_eq!(libc::openpty(&mut here, &mut there, null_mut(), null_mut(), null_mut()), 0);
            (File::from_raw_fd(here), OwnedFd::from_raw_fd(there))
        };
        let child = command(&["ann"]).stdin(there.try_clone().unwrap()).stderr(there).spawn().unwrap();
        let (mut seen, mut bytes) = (Vec::new(), [0; 256]);
        for (question, typed) in [("Password: ", PASSWORD), ("Once more: ", again)] {
            while !seen.ends_with(question.as_bytes()) {
                let n = here.read(&mut bytes).unwrap();
                seen.extend(&bytes[..n]);
            }
            writeln!(here, "{typed}").unwrap();
        }
        // When the program is gone, reading fails.
        while let Ok(n @ 1..) = here.read(&mut bytes) {
            seen.extend(&bytes[..n]);
        }
        let (seen, out) = (String::from_utf8_lossy(&seen), child.wait_with_output().unwrap());
        assert!(!seen.contains("Essig") && seen.contains("not the same") != same, "{seen}");
        assert!(out.status.success() == same && out.stdout.is_empty() != same);
        if same {
            check(&out.stdout, "ann", Mechanism::Sha256);
        }
    }
}
