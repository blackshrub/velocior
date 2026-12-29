use std::process::{Child, Command, Stdio};

/// A server that ends with its test, even if an assertion fails while the server holds the output open.
pub struct Running(pub Child);

pub fn start(command: &mut Command) -> Running {
    Running(command.stdout(Stdio::piped()).spawn().unwrap())
}

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
