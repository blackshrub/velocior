# Contributing

velocior is maintained by [@blackshrub](https://github.com/blackshrub), who also decides what is merged.

## Report an error

[Open an issue](https://github.com/blackshrub/velocior/issues/new) with

- the output of `velocior --version`, or the commit
- how the server was started
- what you did, what you expected and what happened instead
- the client library and its version, if a client is involved

Weaknesses in security do not belong in an issue. [SECURITY.md](SECURITY.md) says how to report them in private.

## Suggest a feature

Look at the [roadmap](docs/ROADMAP.md) first. If the feature is not there, open an issue and describe what you cannot do today. A concrete example helps more than a
design.

## Change the code

**Open an issue first** for everything that changes the behaviour, the protocol, the files on the disk, an option or a dependency. A corrected text or a small repair can come
as a pull request right away.

A pull request is ready to be merged when

- it has one topic, and its description says why the change is needed
- it is based on the current `main`
- a repaired error comes with a test that fails without the repair, and a new feature with tests for what it promises
- a change to the log, the segments or the consumer groups also has a test in the simulation (`tests/simulation`), which ends the server at random moments
- a change in the path of the records comes with results of `bench/compare.sh` from before and after, measured on the same machine. A change that makes one of them worse is
  not merged
- it adds no dependency, unless the issue agreed on one
- these three commands end without an error. Nothing runs them automatically on GitHub

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
```

## Sign your commits off

`git commit -s` adds a line with your name and address:

```text
Signed-off-by: Your Name <you@example.com>
```

With it you confirm the [Developer Certificate of Origin](https://developercertificate.org): you wrote the change, or you have the right to pass it on, and it may be used under the
[GNU Lesser General Public License, version 3](LICENSE). You also allow the maintainer to publish it under other terms, for example in the paid edition. The line stays in the
public history. Commits without it cannot be merged.
