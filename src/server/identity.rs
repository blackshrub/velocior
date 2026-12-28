//! Which cluster this is. The file `identity` in the data folder says it, from the first start on, and so does every segment. So the files of two
//! clusters cannot get mixed up, and Kafka's tools can tell two clusters apart.
use crate::protocol::wire::Uuid;
use std::{
    fs,
    hash::{BuildHasher, Hasher},
    io::{self, ErrorKind::NotFound, Write},
    path::Path,
};

/// The format of everything in the folder. A version that does not know the number leaves the folder alone.
const FORMAT: u32 = 1;

/// Makes the folder, and all folders above it that are missing. They are there after a power cut, too.
pub fn make_folder(folder: &Path) -> io::Result<()> {
    if folder.is_dir() {
        return Ok(());
    }
    let above = folder.parent().filter(|p| !p.as_os_str().is_empty()).unwrap_or(Path::new("."));
    make_folder(above)?;
    fs::create_dir(folder)?;
    sync_folder(above)
}

fn sync_folder(folder: &Path) -> io::Result<()> {
    if cfg!(unix) { fs::File::open(folder)?.sync_all() } else { Ok(()) }
}

/// Reads who the owner of this folder is. A new folder gets one.
pub fn identity(folder: &Path) -> io::Result<Uuid> {
    let path = folder.join("identity");
    let wrong = |why: String| io::Error::other(format!("cannot read the data in {}: {why}", folder.display()));
    let text = match fs::read_to_string(&path) {
        Err(e) if e.kind() == NotFound => {
            if fs::read_dir(folder.join("log")).is_ok_and(|mut files| files.next().is_some()) {
                let why = "an older version wrote it in another format, or the file identity was removed. Put that file back, or start the \
                     older version again and copy the data to a new folder with --follow";
                return Err(wrong(why.into()));
            }
            return create(folder, &path);
        }
        text => text.map_err(|e| wrong(format!("the file identity cannot be read: {e}")))?,
    };
    let line = |name: &str| text.lines().find_map(|l| l.strip_prefix(name)).map(str::trim);
    match line("format ").and_then(|n| n.parse().ok()) {
        Some(FORMAT) => {}
        Some(n) => {
            return Err(wrong(format!("it has format {n}, and this version of velocior only knows format {FORMAT}")));
        }
        None => return Err(wrong("the file identity does not name the format".into())),
    }
    line("cluster ").and_then(Uuid::parse).ok_or_else(|| wrong("the file identity does not name the cluster".into()))
}

fn create(folder: &Path, path: &Path) -> io::Result<Uuid> {
    // The standard library seeds this from the system, and each one is different.
    let random = || std::collections::hash_map::RandomState::new().build_hasher().finish().to_be_bytes();
    let new = || Uuid([random(), random()].concat().try_into().unwrap());
    // Kafka has no ids that begin like an option on the command line.
    let id = std::iter::repeat_with(new).find(|id| !id.to_string().starts_with('-')).unwrap();
    let text = format!("The data of velocior. Do not change this file.\nformat {FORMAT}\ncluster {id}\n");
    let whole = path.with_extension("new");
    let mut file = fs::File::create(&whole)?;
    file.write_all(text.as_bytes())?;
    file.sync_all()?;
    fs::rename(&whole, path)?;
    sync_folder(folder)?;
    Ok(id)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_folder_keeps_its_cluster() {
        let folder = std::env::temp_dir().join(format!("velocior-identity-{}", std::process::id()));
        let new = |name: &str| {
            let folder = folder.join("new").join(name);
            make_folder(&folder).unwrap();
            (identity(&folder).unwrap(), folder)
        };
        let ((a, first), (b, _)) = (new("a"), new("b"));
        assert_ne!(a, b);
        assert_eq!(identity(&first).unwrap(), a);

        let file = first.join("identity");
        let text = fs::read_to_string(&file).unwrap();
        let fails = |text: &str, why: &str| {
            fs::write(&file, text).unwrap();
            let e = identity(&first).unwrap_err().to_string();
            assert!(e.contains(why), "{why}, but: {e}");
        };
        fails(&text.replace("format 1", "format 2"), "only knows format 1");
        fails(&text.replace("format 1", ""), "does not name the format");
        fails(&text.replace(&a.to_string(), "AAA"), "does not name the cluster");
        fails("", "does not name the format");
        // A later version may add lines.
        fs::write(&file, text + "more 5\n").unwrap();
        assert_eq!(identity(&first).unwrap(), a);

        // Data without an owner is not taken over.
        fs::remove_file(&file).unwrap();
        fs::create_dir(first.join("log")).unwrap();
        assert_ne!(identity(&first).unwrap(), a);
        fs::remove_file(&file).unwrap();
        fs::write(first.join("log/1.chunk"), "").unwrap();
        assert!(identity(&first).unwrap_err().to_string().contains("in another format"));
        fs::remove_dir_all(folder).unwrap();
    }
}
