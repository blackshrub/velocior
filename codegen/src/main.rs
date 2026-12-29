//! Writes `src/protocol/messages.rs` from the definitions in `protocol/messages`, which come from Apache Kafka. The simulation gets a file that
//! makes requests of every kind with arbitrary contents.
//! Run `cargo run -p codegen` after a definition changes. `cargo run -p codegen -- --check` fails when the file is out of date.
use serde_json::Value;
use std::{collections::BTreeMap, fmt::Write as _, fs, path::Path};

type Range = Option<(i16, i16)>;

struct Field {
    name: String,
    kind: String,
    versions: (i16, i16),
    nullable: Range,
    tag: Option<(u32, (i16, i16))>,
    default: Option<String>,
    never_compact: bool,
    about: String,
}

struct Message {
    name: String,
    key: i16,
    valid: (i16, i16),
    flexible: i16,
    structs: BTreeMap<String, Vec<Field>>,
}

fn range(v: &Value) -> Range {
    let s = v.as_str()?.trim();
    match s.split_once('-') {
        _ if s.is_empty() || s == "none" => None,
        Some((a, b)) => Some((a.parse().unwrap(), b.parse().unwrap())),
        None if s.ends_with('+') => Some((s[..s.len() - 1].parse().unwrap(), i16::MAX)),
        None => s.parse().ok().map(|x| (x, x)),
    }
}

fn snake(name: &str) -> String {
    let c: Vec<char> = name.chars().collect();
    let mut o = String::new();
    for (i, x) in c.iter().enumerate() {
        let after_small = i > 0 && !c[i - 1].is_uppercase();
        let before_small = i > 0 && c.get(i + 1).is_some_and(|n| n.is_lowercase());
        if x.is_uppercase() && (after_small || before_small) {
            o.push('_');
        }
        o.extend(x.to_lowercase());
    }
    if matches!(&*o, "type" | "match") { format!("r#{o}") } else { o }
}

fn fields(list: &Value, structs: &mut BTreeMap<String, Vec<Field>>) -> Vec<Field> {
    let mut out = Vec::new();
    for f in list.as_array().into_iter().flatten() {
        let kind = f["type"].as_str().unwrap().to_string();
        if f["fields"].is_array() {
            let inner = fields(&f["fields"], structs);
            structs.insert(kind.trim_start_matches("[]").to_string(), inner);
        }
        let versions = range(&f["versions"]);
        let tagged = range(&f["taggedVersions"]);
        out.push(Field {
            name: snake(f["name"].as_str().unwrap()),
            kind,
            versions: versions.or(tagged).unwrap(),
            nullable: range(&f["nullableVersions"]),
            tag: tagged.map(|r| (f["tag"].as_u64().unwrap() as u32, r)),
            default: match &f["default"] {
                Value::Null => None,
                Value::String(s) => Some(s.clone()),
                other => Some(other.to_string()),
            },
            never_compact: f["flexibleVersions"].as_str() == Some("none"),
            about: f["about"].as_str().unwrap_or("").to_string(),
        });
    }
    out
}

fn load(path: &Path) -> Message {
    let text = fs::read_to_string(path).unwrap();
    let text: String = text.lines().filter(|l| !l.trim_start().starts_with("//")).collect::<Vec<_>>().join("\n");
    let j: Value = serde_json::from_str(&text).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
    let name = j["name"].as_str().unwrap().to_string();
    let mut structs = BTreeMap::new();
    for s in j["commonStructs"].as_array().into_iter().flatten() {
        let f = fields(&s["fields"], &mut structs);
        structs.insert(s["name"].as_str().unwrap().to_string(), f);
    }
    let top = fields(&j["fields"], &mut structs);
    structs.insert(name.clone(), top);
    let mut valid = range(&j["validVersions"]).unwrap();
    // The version with two-phase commit is accepted (KIP-939). The server offers it only where somebody has turned that on.
    if j["latestVersionUnstable"].as_bool() == Some(true) && name != "InitProducerIdRequest" {
        valid.1 -= 1;
    }
    Message {
        key: j["apiKey"].as_i64().unwrap() as i16,
        valid,
        flexible: range(&j["flexibleVersions"]).map_or(i16::MAX, |r| r.0),
        name,
        structs,
    }
}

impl Message {
    fn borrows(&self, name: &str) -> bool {
        self.structs[name].iter().any(|f| match f.kind.trim_start_matches("[]") {
            "string" | "bytes" | "records" => true,
            k => self.structs.contains_key(k) && self.borrows(k),
        })
    }

    fn named(&self, name: &str) -> String {
        if self.borrows(name) { format!("{name}<'a>") } else { name.to_string() }
    }

    fn one(&self, kind: &str) -> String {
        match kind {
            "bool" => "bool".into(),
            "int8" => "i8".into(),
            "int16" => "i16".into(),
            "uint16" => "u16".into(),
            "int32" => "i32".into(),
            "uint32" => "u32".into(),
            "int64" => "i64".into(),
            "float64" => "f64".into(),
            "uuid" => "Uuid".into(),
            "string" => "&'a str".into(),
            "bytes" => "&'a [u8]".into(),
            "records" => "Records<'a>".into(),
            k => self.named(k),
        }
    }

    fn rust_type(&self, f: &Field) -> String {
        let t = match f.kind.strip_prefix("[]") {
            Some(k) => format!("Vec<{}>", self.one(k)),
            None => self.one(&f.kind),
        };
        if f.nullable.is_some() && f.kind != "records" { format!("Option<{t}>") } else { t }
    }

    fn default(&self, f: &Field) -> String {
        let d = f.default.as_deref();
        if f.kind == "records" {
            return "Records::Null".into();
        }
        if f.nullable.is_some() {
            let empty = match f.kind.as_str() {
                "string" => "Some(\"\")".to_string(),
                "bytes" => "Some(&[])".to_string(),
                k if k.starts_with("[]") => "Some(Vec::new())".to_string(),
                k => format!("Some({k}::default())"),
            };
            return if d == Some("null") { "None".into() } else { empty };
        }
        match f.kind.as_str() {
            "bool" => (d == Some("true")).to_string(),
            "string" => format!("{:?}", d.unwrap_or("")),
            "bytes" => "&[]".into(),
            "uuid" => "Uuid::ZERO".into(),
            "float64" => format!("{:?}", d.map_or(0.0, |x| x.parse::<f64>().unwrap())),
            k if k.starts_with("[]") => "Vec::new()".into(),
            k if self.structs.contains_key(k) => format!("{k}::default()"),
            _ => match d.unwrap_or("0") {
                "" => "0".into(),
                h if h.starts_with("0x") => i64::from_str_radix(&h[2..], 16).unwrap().to_string(),
                n => n.into(),
            },
        }
    }

    fn within(&self, r: (i16, i16)) -> Option<String> {
        match (r.0 > self.valid.0, r.1 < self.valid.1) {
            (false, false) => None,
            (true, false) => Some(format!("v >= {}", r.0)),
            (false, true) => Some(format!("v <= {}", r.1)),
            (true, true) if r.0 == r.1 => Some(format!("v == {}", r.0)),
            (true, true) => Some(format!("({}..={}).contains(&v)", r.0, r.1)),
        }
    }

    fn read(&self, kind: &str, compact: &str) -> String {
        match kind {
            "string" => format!("r.str({compact})?"),
            "bytes" => format!("r.bytes({compact})?"),
            "records" => format!("r.records({compact})?"),
            k if self.structs.contains_key(k) => format!("{k}::read(r, v)?"),
            k => format!("r.{}()?", self.one(k).to_lowercase()),
        }
    }

    fn write(&self, kind: &str, x: &str, compact: &str) -> String {
        match kind {
            "string" => format!("w.str({x}, {compact})"),
            "bytes" => format!("w.bytes({x}, {compact})"),
            "records" => format!("w.records({x}, {compact})"),
            k if self.structs.contains_key(k) => format!("{x}.write(w, v)"),
            k => format!("w.{}({x})", self.one(k).to_lowercase()),
        }
    }

    fn read_field(&self, f: &Field) -> String {
        let c = if f.never_compact { "false" } else { "compact" };
        let null = f.nullable.is_some();
        match f.kind.strip_prefix("[]") {
            Some(k) => {
                let item = self.read(k, c);
                if null {
                    format!("r.maybe_list({c}, |r| Ok({item}))?")
                } else {
                    format!("r.list({c}, |r| Ok({item}))?")
                }
            }
            None => match f.kind.as_str() {
                "string" if null => format!("r.maybe_str({c})?"),
                "bytes" if null => format!("r.maybe_bytes({c})?"),
                k if null && self.structs.contains_key(k) => {
                    format!("if r.i8()? < 0 {{ None }} else {{ Some({k}::read(r, v)?) }}")
                }
                k => self.read(k, c),
            },
        }
    }

    fn write_field(&self, f: &Field) -> String {
        let c = if f.never_compact { "false" } else { "compact" };
        let (x, null) = (format!("self.{}", f.name), f.nullable.is_some());
        match f.kind.strip_prefix("[]") {
            Some(k) => {
                let copy = !self.structs.contains_key(k);
                let item = self.write(k, if copy { "*x" } else { "x" }, c);
                let list = if null { format!("{x}.as_deref()") } else { format!("Some(&{x}[..])") };
                format!("w.list({list}, {c}, |w, x| {item})")
            }
            None => match f.kind.as_str() {
                "string" if null => format!("w.maybe_str({x}, {c})"),
                "bytes" if null => format!("w.maybe_bytes({x}, {c})"),
                "records" => format!("w.records(&{x}, {c})"),
                k if null && self.structs.contains_key(k) => {
                    format!("match &{x} {{ None => w.i8(-1), Some(x) => {{ w.i8(1); x.write(w, v) }} }}")
                }
                k => self.write(k, &x, c),
            },
        }
    }

    fn emit(&self, o: &mut String) {
        let flexible = self.flexible;
        writeln!(o, "\npub use {0}::{1};\npub mod {0} {{\n    use super::*;", snake(&self.name), self.name).unwrap();
        for (name, list) in &self.structs {
            let (full, borrows) = (self.named(name), self.borrows(name));
            let life = if borrows { "<'a>" } else { "" };
            let source = if borrows { "'a" } else { "'_" };
            writeln!(o, "\n#[derive(Debug, Clone, PartialEq)]\npub struct {full} {{").unwrap();
            for f in list {
                if !f.about.is_empty() {
                    writeln!(
                        o,
                        "/// {}",
                        f.about.replace('\n', " ").replace('[', "\\[").replace(']', "\\]").replace('<', "\\<")
                    )
                    .unwrap();
                }
                writeln!(o, "pub {}: {},", f.name, self.rust_type(f)).unwrap();
            }
            writeln!(
                o,
                "}}\nimpl Default for {}{} {{ fn default() -> Self {{ Self {{",
                name,
                if borrows { "<'_>" } else { "" }
            )
            .unwrap();
            for f in list {
                writeln!(o, "{}: {},", f.name, self.default(f)).unwrap();
            }
            writeln!(o, "}} }} }}\nimpl{life} {full} {{").unwrap();
            let compact = if flexible == i16::MAX {
                "false".into()
            } else if flexible <= self.valid.0 {
                "true".into()
            } else {
                format!("v >= {flexible}")
            };
            // Reading.
            writeln!(o, "pub fn read(r: &mut Reader<{source}>, v: i16) -> Result<Self, Malformed> {{ let compact = {compact}; let _ = v; let mut s = Self::default();").unwrap();
            for f in list.iter().filter(|f| f.tag.is_none_or(|t| t.1.0 > self.valid.0.max(f.versions.0))) {
                let until = f.tag.map_or(f.versions, |t| (f.versions.0, t.1.0 - 1));
                let set = format!("s.{} = {};", f.name, self.read_field(f));
                match self.within(until) {
                    None => writeln!(o, "{set}").unwrap(),
                    Some(when) => writeln!(o, "if {when} {{ {set} }}").unwrap(),
                }
            }
            let tags: Vec<_> = list.iter().filter_map(|f| f.tag.map(|t| (f, t.0, t.1))).collect();
            if tags.is_empty() {
                writeln!(o, "if compact {{ r.skip_tags()?; }}").unwrap();
            } else {
                writeln!(o, "if compact {{ r.tags(|tag, r| {{ match tag {{").unwrap();
                for (f, tag, _) in &tags {
                    writeln!(o, "{tag} => s.{} = {},", f.name, self.read_field(f)).unwrap();
                }
                writeln!(o, "_ => {{}} }} Ok(()) }})?; }}").unwrap();
            }
            writeln!(o, "Ok(s) }}").unwrap();
            // Writing.
            // Let the caller stream lists that can cover every partition or every configured group.
            let stream = match name.as_str() {
                "MetadataResponse" => Some("topics"),
                "ListConfigResourcesResponse" => Some("config_resources"),
                "MetadataResponseTopic" => Some("partitions"),
                _ => None,
            };
            writeln!(o, "pub fn write(&self, w: &mut Writer, v: i16) {{").unwrap();
            if let Some(field) = stream {
                let f = list.iter().find(|f| f.name == field).unwrap();
                writeln!(o, "self.write_with_{field}(w, v, |w, compact| {}); }}", self.write_field(f)).unwrap();
                writeln!(o, "pub(crate) fn write_with_{field}(&self, w: &mut Writer, v: i16, {field}: impl FnOnce(&mut Writer, bool)) {{").unwrap();
            }
            writeln!(o, "let compact = {compact}; let _ = v;").unwrap();
            for f in list.iter().filter(|f| f.tag.is_none_or(|t| t.1.0 > self.valid.0.max(f.versions.0))) {
                let until = f.tag.map_or(f.versions, |t| (f.versions.0, t.1.0 - 1));
                let put = if stream == Some(f.name.as_str()) {
                    format!("{}(w, compact);", f.name)
                } else {
                    format!("{};", self.write_field(f))
                };
                match self.within(until) {
                    None => writeln!(o, "{put}").unwrap(),
                    Some(when) => writeln!(o, "if {when} {{ {put} }}").unwrap(),
                }
            }
            if tags.is_empty() {
                writeln!(o, "if compact {{ w.uvarint(0); }}").unwrap();
            } else {
                writeln!(o, "if compact {{ let mut tags = Tags::default();").unwrap();
                for (f, tag, since) in &tags {
                    let when = self.within(*since).map(|x| format!("{x} && ")).unwrap_or_default();
                    writeln!(
                        o,
                        "if {when}self.{} != {} {{ tags.add({tag}, |w| {}); }}",
                        f.name,
                        self.default(f),
                        self.write_field(f)
                    )
                    .unwrap();
                }
                writeln!(o, "tags.write(w); }}").unwrap();
            }
            writeln!(o, "}} }}").unwrap();
        }
        let top = self.named(&self.name);
        let request = self.name.ends_with("Request");
        writeln!(
            o,
            "impl<'a> Message<'a> for {top} {{ const KEY: i16 = {}; const VERSIONS: (i16, i16) = ({}, {}); const FLEXIBLE: i16 = {}; const REQUEST: bool = {request};\nfn decode(r: &mut Reader<'a>, v: i16) -> Result<Self, Malformed> {{ Self::read(r, v) }}\nfn encode(&self, w: &mut Writer, v: i16) {{ self.write(w, v) }} }}\n}}",
            self.key, self.valid.0, self.valid.1, flexible
        )
        .unwrap();
    }
}

impl Message {
    /// How to make a value for this field. The names help to find one that means something.
    fn any(&self, of: &str, f: &Field) -> String {
        let one = |k: &str| match k {
            "string" => format!("p.str({of:?}, {:?})", f.name),
            "bytes" => "p.bytes()".into(),
            "records" => "p.records()".into(),
            "bool" => "p.bool()".into(),
            "uuid" => "p.uuid()".into(),
            k if self.structs.contains_key(k) => "Any::any(p)".into(),
            k => format!("p.number({:?}) as {}", f.name, self.one(k)),
        };
        let value = match f.kind.strip_prefix("[]") {
            Some(k) => format!("p.list(|p| {})", one(k)),
            None => one(&f.kind),
        };
        if f.nullable.is_some() && f.kind != "records" { format!("p.maybe(|p| {value})") } else { value }
    }

    fn emit_any(&self, o: &mut String) {
        for (name, list) in &self.structs {
            let full = format!("{}::{}", snake(&self.name), self.named(name));
            writeln!(o, "\nimpl<'a> Any<'a> for {full} {{ fn any(p: &mut Pool<'a>) -> Self {{ Self {{").unwrap();
            list.iter().for_each(|f| writeln!(o, "{}: {},", f.name, self.any(name, f)).unwrap());
            writeln!(o, "}} }} }}").unwrap();
        }
    }
}

/// Writes a file, or only looks whether it is still the same. Returns whether it is.
fn store(root: &Path, path: &str, text: &str, check: bool) -> bool {
    let (out, new) = (root.join(path), root.join("target-generated.rs"));
    fs::write(&new, text).unwrap();
    let ok = std::process::Command::new("rustfmt")
        .args(["--edition", "2024", "--config-path"])
        .arg(root)
        .arg(&new)
        .status()
        .unwrap()
        .success();
    assert!(ok, "rustfmt refused the generated code, see {}", new.display());
    let same = fs::read(&out).ok() == fs::read(&new).ok();
    if check {
        fs::remove_file(&new).unwrap()
    } else {
        fs::rename(&new, &out).unwrap()
    }
    same
}

fn main() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
    let mut files: Vec<_> = fs::read_dir(root.join("protocol/messages")).unwrap().map(|e| e.unwrap().path()).collect();
    files.sort();
    let messages: Vec<Message> =
        files.iter().filter(|p| p.extension().is_some_and(|x| x == "json")).map(|p| load(p)).collect();
    let mut o = String::from(
        "// Generated by `cargo run -p codegen` from protocol/messages. Do not edit.\n#![allow(clippy::all, unused_variables, unused_mut)]\nuse super::wire::{Malformed, Message, Reader, Records, Tags, Uuid, Writer};\n",
    );
    let mut apis: Vec<_> = messages.iter().filter(|m| m.name.ends_with("Request")).collect();
    apis.sort_by_key(|m| m.key);
    writeln!(o, "\n/// Key, name, first version, last version, first version with compact fields.\npub const APIS: &[(i16, &str, i16, i16, i16)] = &[").unwrap();
    for m in &apis {
        writeln!(
            o,
            "({}, {:?}, {}, {}, {}),",
            m.key,
            m.name.trim_end_matches("Request"),
            m.valid.0,
            m.valid.1,
            m.flexible
        )
        .unwrap();
    }
    writeln!(o, "];").unwrap();
    let names: Vec<_> = messages.iter().map(|m| m.name.as_str()).collect();
    writeln!(o, "\n/// Calls a macro with the name of every message.\n#[macro_export]\nmacro_rules! every_message {{ ($call:ident) => {{ $call!({}); }}; }}", names.join(", ")).unwrap();
    messages.iter().for_each(|m| m.emit(&mut o));
    let mut t = String::from(
        "// Generated by `cargo run -p codegen` from protocol/messages. Do not edit.\n#![allow(clippy::all)]\nuse crate::hostile::{Any, Pool, check};\nuse velocior::protocol::messages::*;\n",
    );
    writeln!(t, "\n/// A request of one kind: its version and its bytes.\npub fn request(p: &mut Pool<'_>, key: i16) -> (i16, Vec<u8>) {{ match key {{").unwrap();
    apis.iter().for_each(|m| writeln!(t, "{} => p.ask::<{}>(),", m.key, m.name).unwrap());
    writeln!(t, "_ => panic!(\"there is no request {{key}}\"), }} }}").unwrap();
    writeln!(t, "\n/// Reads the answer to a request of one kind.\npub fn answer(key: i16, version: i16, bytes: &[u8]) {{ match key {{").unwrap();
    for m in &apis {
        writeln!(t, "{} => check::<{}Response>(bytes, version),", m.key, m.name.trim_end_matches("Request")).unwrap();
    }
    writeln!(t, "_ => panic!(\"there is no request {{key}}\"), }} }}").unwrap();
    apis.iter().for_each(|m| m.emit_any(&mut t));
    let check = std::env::args().any(|a| a == "--check");
    for (path, text) in [("src/protocol/messages.rs", &o), ("tests/simulation/any.rs", &t)] {
        let same = store(root, path, text, check);
        assert!(same || !check, "{path} is out of date: run `cargo run -p codegen`");
    }
    println!("{} messages, {} requests", messages.len(), apis.len());
}
