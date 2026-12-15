//! A task's batches kept in a store every site can reach, so a runner at
//! another site can apply them. One site reads the source and puts every
//! batch here; a runner at each other site applies only its own targets and
//! records here how far each one got. Under the store's prefix, per task:
//!
//! ```text
//! <task>/capture.json                               where reading stands
//! <task>/<generation>/changes/<seq>/manifest.json   a batch, as stored
//! <task>/<generation>/changes/<seq>/<sha256>.parquet
//! <task>/applied/<target>.json                      a target at another site
//! ```
//!
//! A generation begins when a task first puts a batch here, and again after
//! a reset, so a batch numbered again after a reset is never taken for the
//! one it replaced. A batch's files are named by their digest, so two runners
//! that both read the source never overwrite each other's files, and its
//! manifest is written only where none is, so the second of them is refused.

use super::state::{CaptureState, TargetState};
use super::store::{self, Manifest};
use super::task::StoreSpec;
use futures_util::StreamExt;
use object_store::aws::{AmazonS3Builder, AmazonS3ConfigKey};
use object_store::azure::{AzureConfigKey, MicrosoftAzureBuilder};
use object_store::gcp::{GoogleCloudStorageBuilder, GoogleConfigKey};
use object_store::path::Path as Key;
use object_store::{ClientOptions, GetOptions, ObjectStore, ObjectStoreExt, ObjectStoreScheme, PutMode, PutOptions, PutPayload};
use serde::{Deserialize, Serialize};
use std::io::Write;
use std::path::Path;

/// The format of what is written here, so a later Duckle can tell.
pub const FORMAT: u32 = 1;

/// A file larger than this goes up in parts, each retried on its own.
const PART: usize = 32 * 1024 * 1024;

/// What the site that reads the source publishes after every batch it puts
/// here.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct Published {
    pub format: u32,
    pub task: String,
    pub generation: String,
    /// The oldest batch still here; those before it were pruned.
    pub first_seq: u64,
    /// The targets the reading site's definition names. A batch is pruned
    /// once each of them has it, so a target it does not name could find
    /// its batches gone.
    pub targets: Vec<String>,
    /// What the reading site keeps: the last batch here, the tables' shapes.
    pub capture: CaptureState,
}

/// How far a target at another site got, in a generation.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct Applied {
    pub format: u32,
    pub generation: String,
    pub site: String,
    pub state: TargetState,
}

/// What the store holds of the site that reads the source.
pub enum Pointer {
    /// Nothing yet.
    Missing,
    /// Still what was read with the tag asked with.
    Unchanged,
    /// What it published, with the tag to ask with next time.
    Changed(Box<Published>, Option<String>),
}

pub struct Bucket {
    store: Box<dyn ObjectStore>,
    /// The store's prefix and the task's name.
    root: Key,
    rt: tokio::runtime::Runtime,
    /// Whether a read can be skipped while an object's tag is unchanged. A
    /// folder's tag is a file's time and size, which two writes in one tick
    /// of the clock can share, so a folder is read whole, at no cost.
    conditional: bool,
}

/// A new generation's name: when it began, and enough at random that two
/// begun in the same second differ.
pub fn new_generation() -> String {
    let id = uuid::Uuid::new_v4().simple().to_string();
    format!("{}-{}", chrono::Utc::now().format("%Y%m%dT%H%M%SZ"), &id[..8])
}

impl Bucket {
    /// The task's part of a store. Nothing is read yet: a store out of reach
    /// is found out by the first read or write.
    pub fn open(spec: &StoreSpec, task: &str) -> Result<Bucket, String> {
        let (store, prefix, conditional) = build(spec)?;
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|e| format!("start the store's client: {e}"))?;
        Ok(Bucket { store, root: prefix.join(task), rt, conditional })
    }

    fn key(&self, rel: &str) -> Key {
        rel.split('/').filter(|p| !p.is_empty()).fold(self.root.clone(), |k, part| k.join(part))
    }

    fn get(&self, rel: &str) -> Result<Option<Vec<u8>>, String> {
        let key = self.key(rel);
        self.rt
            .block_on(async {
                match self.store.get(&key).await {
                    Ok(r) => r.bytes().await.map(|b| Some(b.to_vec())),
                    Err(object_store::Error::NotFound { .. }) => Ok(None),
                    Err(e) => Err(e),
                }
            })
            .map_err(|e| format!("read {key} in the store: {e}"))
    }

    fn put(&self, rel: &str, bytes: Vec<u8>) -> Result<(), String> {
        let key = self.key(rel);
        self.rt
            .block_on(async {
                if bytes.len() <= PART {
                    return self.store.put(&key, PutPayload::from(bytes)).await.map(|_| ());
                }
                let upload = self.store.put_multipart(&key).await?;
                let mut parts = object_store::WriteMultipart::new_with_chunk_size(upload, PART);
                for chunk in bytes.chunks(PART) {
                    parts.wait_for_capacity(4).await?;
                    parts.write(chunk);
                }
                parts.finish().await.map(|_| ())
            })
            .map_err(|e| format!("write {key} in the store: {e}"))
    }

    /// Write where nothing is. False when something is there already.
    fn put_new(&self, rel: &str, bytes: Vec<u8>) -> Result<bool, String> {
        let key = self.key(rel);
        let opts = PutOptions { mode: PutMode::Create, ..Default::default() };
        match self.rt.block_on(self.store.put_opts(&key, PutPayload::from(bytes), opts)) {
            Ok(_) => Ok(true),
            Err(object_store::Error::AlreadyExists { .. }) => Ok(false),
            Err(e) => Err(format!("write {key} in the store: {e}")),
        }
    }

    /// Write a file from the store to `path`, a piece at a time.
    fn fetch(&self, rel: &str, path: &Path) -> Result<(), String> {
        let key = self.key(rel);
        self.rt.block_on(async {
            let mut pieces =
                self.store.get(&key).await.map_err(|e| format!("read {key} in the store: {e}"))?.into_stream();
            let mut file = std::fs::File::create(path).map_err(|e| format!("create {}: {e}", path.display()))?;
            while let Some(piece) = pieces.next().await {
                let piece = piece.map_err(|e| format!("read {key} in the store: {e}"))?;
                file.write_all(&piece).map_err(|e| format!("write {}: {e}", path.display()))?;
            }
            file.sync_all().map_err(|e| format!("write {}: {e}", path.display()))
        })
    }

    fn delete_under(&self, rel: &str) -> Result<(), String> {
        let prefix = self.key(rel);
        self.rt
            .block_on(async {
                let found: Vec<_> = self.store.list(Some(&prefix)).collect().await;
                for meta in found {
                    match self.store.delete(&meta?.location).await {
                        Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
                        Err(e) => return Err(e),
                    }
                }
                Ok(())
            })
            .map_err(|e| format!("delete {prefix} in the store: {e}"))
    }

    pub fn published(&self) -> Result<Option<Published>, String> {
        let Some(bytes) = self.get("capture.json")? else {
            return Ok(None);
        };
        read_published(&bytes).map(Some)
    }

    /// What the site that reads the source published, read whole only once
    /// it is no longer what `seen`, the tag it was read with, says: another
    /// site asks every pass, and a publication carries every table's shape.
    pub fn published_since(&self, seen: Option<&str>) -> Result<Pointer, String> {
        let key = self.key("capture.json");
        let opts = GetOptions::new().with_if_none_match(seen.filter(|_| self.conditional));
        let got = self
            .rt
            .block_on(async {
                match self.store.get_opts(&key, opts).await {
                    Ok(r) => {
                        let tag = r.meta.e_tag.clone();
                        r.bytes().await.map(|b| Some(Some((b.to_vec(), tag))))
                    }
                    Err(object_store::Error::NotFound { .. }) => Ok(None),
                    Err(object_store::Error::NotModified { .. }) => Ok(Some(None)),
                    Err(e) => Err(e),
                }
            })
            .map_err(|e| format!("read {key} in the store: {e}"))?;
        Ok(match got {
            None => Pointer::Missing,
            Some(None) => Pointer::Unchanged,
            Some(Some((bytes, tag))) => Pointer::Changed(Box::new(read_published(&bytes)?), tag),
        })
    }

    pub fn publish(&self, p: &Published) -> Result<(), String> {
        self.put("capture.json", serde_json::to_vec_pretty(p).map_err(|e| e.to_string())?)
    }

    /// Put a stored batch here: its files first, then its manifest, only
    /// where none is. A manifest already here that differs was written by
    /// another runner reading the same source.
    pub fn upload(&self, workspace: &Path, task: &str, generation: &str, seq: u64) -> Result<(), String> {
        let m = store::read_manifest(workspace, task, seq)?;
        store::verify(workspace, task, &m)?;
        let dir = store::batch_dir(workspace, task, seq);
        let batch = format!("{generation}/changes/{seq:012}");
        for t in &m.tables {
            let path = dir.join(&t.file);
            let bytes = std::fs::read(&path).map_err(|e| format!("read {}: {e}", path.display()))?;
            self.put(&format!("{batch}/{}.parquet", t.sha256), bytes)?;
        }
        let path = dir.join("manifest.json");
        let manifest = std::fs::read(&path).map_err(|e| format!("read {}: {e}", path.display()))?;
        if self.put_new(&format!("{batch}/manifest.json"), manifest.clone())? {
            return Ok(());
        }
        match self.get(&format!("{batch}/manifest.json"))? {
            // Put by this site, on a pass that stopped before saying so.
            Some(there) if there == manifest => Ok(()),
            _ => Err(format!(
                "batch {seq} is in the store already, put there by another runner: only one site may read the source. \
                 Stop the other one, or give this one the site it applies (DUCKLE_REPLICATION_SITE)"
            )),
        }
    }

    /// Bring a batch from the store into this workspace's own, checked
    /// against its manifest before it counts. False when the store has no
    /// such batch.
    pub fn download(&self, workspace: &Path, task: &str, generation: &str, seq: u64) -> Result<bool, String> {
        let batch = format!("{generation}/changes/{seq:012}");
        let Some(bytes) = self.get(&format!("{batch}/manifest.json"))? else {
            return Ok(false);
        };
        check_format(&bytes, &format!("the manifest of batch {seq}"), store::FORMAT)?;
        let m: Manifest =
            serde_json::from_slice(&bytes).map_err(|e| format!("batch {seq} in the store has no manifest this Duckle reads: {e}"))?;
        if m.seq != seq || m.task != task {
            return Err(format!("the manifest of batch {seq} in the store describes another batch"));
        }
        if store::batch_dir(workspace, task, seq).join("manifest.json").is_file() {
            return Ok(true);
        }
        let partial = store::changes_dir(workspace, task).join(format!("{seq:012}.partial-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&partial);
        std::fs::create_dir_all(&partial).map_err(|e| format!("create {}: {e}", partial.display()))?;
        let filled = (|| {
            for t in &m.tables {
                if t.sha256.len() != 64 || !t.sha256.bytes().all(|b| b.is_ascii_hexdigit()) {
                    return Err(format!("batch {seq} in the store names a file by '{}', which is not a digest", t.sha256));
                }
                let path = store::file_in(&partial, seq, &t.file)?;
                self.fetch(&format!("{batch}/{}.parquet", t.sha256), &path)?;
            }
            std::fs::write(partial.join("manifest.json"), &bytes).map_err(|e| format!("write the manifest of batch {seq}: {e}"))?;
            store::verify_in(&partial, &m)
        })();
        if let Err(e) = filled {
            let _ = std::fs::remove_dir_all(&partial);
            return Err(e);
        }
        std::fs::rename(&partial, store::batch_dir(workspace, task, seq)).map_err(|e| {
            let _ = std::fs::remove_dir_all(&partial);
            format!("store batch {seq}: {e}")
        })?;
        Ok(true)
    }

    pub fn applied(&self, target: &str) -> Result<Option<Applied>, String> {
        let Some(bytes) = self.get(&format!("applied/{target}.json"))? else {
            return Ok(None);
        };
        check_format(&bytes, &format!("applied/{target}.json"), FORMAT)?;
        serde_json::from_slice(&bytes).map(Some).map_err(|e| format!("applied/{target}.json in the store is not one this Duckle reads: {e}"))
    }

    pub fn record_applied(&self, target: &str, a: &Applied) -> Result<(), String> {
        self.put(&format!("applied/{target}.json"), serde_json::to_vec_pretty(a).map_err(|e| e.to_string())?)
    }

    /// Delete the batches `from..=upto` older than `retain_hours`, oldest
    /// first, stopping at the first one too young. Returns the oldest left.
    pub fn prune(&self, generation: &str, from: u64, upto: u64, retain_hours: u64) -> Result<u64, String> {
        let cutoff = chrono::Utc::now() - chrono::Duration::hours(retain_hours as i64);
        let mut first = from;
        for seq in from..=upto {
            let batch = format!("{generation}/changes/{seq:012}");
            let made = self
                .get(&format!("{batch}/manifest.json"))?
                .and_then(|b| serde_json::from_slice::<Manifest>(&b).ok())
                .and_then(|m| chrono::DateTime::parse_from_rfc3339(&m.created_at).ok());
            if made.is_some_and(|t| t.with_timezone(&chrono::Utc) > cutoff) {
                break;
            }
            self.delete_under(&batch)?;
            first = seq + 1;
        }
        Ok(first)
    }

    /// Delete what earlier generations left: a reset begins a new one.
    pub fn drop_other_generations(&self, generation: &str) -> Result<(), String> {
        let listed = self
            .rt
            .block_on(self.store.list_with_delimiter(Some(&self.root)))
            .map_err(|e| format!("list {} in the store: {e}", self.root))?;
        for folder in listed.common_prefixes.iter().filter_map(|p| p.filename()) {
            if folder != generation && folder != "applied" {
                self.delete_under(folder)?;
            }
        }
        Ok(())
    }

    /// Delete everything the task keeps here.
    pub fn remove_all(&self) -> Result<(), String> {
        self.delete_under("")
    }
}

fn read_published(bytes: &[u8]) -> Result<Published, String> {
    check_format(bytes, "capture.json", FORMAT)?;
    serde_json::from_slice(bytes).map_err(|e| format!("capture.json in the store is not one this Duckle reads: {e}"))
}

/// Refuse what another Duckle wrote in a format this one does not read,
/// before reading the rest, whose shape may have changed with it.
fn check_format(bytes: &[u8], what: &str, want: u32) -> Result<(), String> {
    #[derive(Deserialize)]
    struct Head {
        format: u32,
    }
    let head: Head = serde_json::from_slice(bytes).map_err(|e| format!("{what} in the store is not one this Duckle reads: {e}"))?;
    if head.format != want {
        return Err(format!(
            "{what} in the store is format {}, and this Duckle reads {want}: run the same Duckle at every site",
            head.format
        ));
    }
    Ok(())
}

/// The store and the prefix inside it that the definition names, and
/// whether its tags follow its objects' contents.
fn build(spec: &StoreSpec) -> Result<(Box<dyn ObjectStore>, Key, bool), String> {
    let url = spec.url.trim();
    let options = spec.options()?;
    let folder = |dir: &Path| -> Result<(Box<dyn ObjectStore>, Key, bool), String> {
        if !options.is_empty() {
            return Err("store.storageOptions are for a cloud store; a folder takes none".into());
        }
        std::fs::create_dir_all(dir).map_err(|e| format!("create the store folder {}: {e}", dir.display()))?;
        // A folder emptied by a prune goes too, as nothing else would remove it.
        let fs = object_store::local::LocalFileSystem::new_with_prefix(dir)
            .map_err(|e| format!("open the store folder {}: {e}", dir.display()))?
            .with_automatic_cleanup(true);
        Ok((Box::new(fs), Key::default(), false))
    };
    if !url.contains("://") {
        return folder(Path::new(url));
    }
    let parsed = url::Url::parse(url).map_err(|e| format!("store.url '{url}' is not a URL: {e}"))?;
    if parsed.scheme() == "file" {
        let dir = parsed.to_file_path().map_err(|_| format!("store.url '{url}' names no folder"))?;
        return folder(&dir);
    }
    let (scheme, path) = ObjectStoreScheme::parse(&parsed).map_err(|e| format!("store.url '{url}': {e}"))?;
    let prefix = Key::parse(path).map_err(|e| format!("store.url '{url}': {e}"))?;
    let unknown = |k: &str| format!("store.storageOptions.{k} is not an option this store takes");
    let client = client_options();
    // Each store's builder, from the environment first (AWS_*, GOOGLE_*,
    // AZURE_*, as their own tools read them), then the definition's options.
    // Giving it Duckle's client replaces the client settings the environment
    // gave it (AWS_ALLOW_HTTP, AWS_PROXY_URL and the like), so those go into
    // Duckle's client first.
    macro_rules! built {
        ($builder:ident, $key:ident, $prefix:literal) => {{
            let mut client = client;
            for (k, v) in std::env::vars().filter(|(k, _)| k.starts_with($prefix)) {
                if let Ok($key::Client(c)) = k.to_ascii_lowercase().parse::<$key>() {
                    client = client.with_config(c, v);
                }
            }
            let mut b = $builder::from_env().with_client_options(client).with_url(url);
            for (k, v) in &options {
                b = b.with_config(k.to_ascii_lowercase().parse().map_err(|_| unknown(k))?, v);
            }
            Box::new(b.build().map_err(|e| format!("store.url '{url}': {e}"))?) as Box<dyn ObjectStore>
        }};
    }
    let store = match scheme {
        ObjectStoreScheme::AmazonS3 => built!(AmazonS3Builder, AmazonS3ConfigKey, "AWS_"),
        ObjectStoreScheme::GoogleCloudStorage => built!(GoogleCloudStorageBuilder, GoogleConfigKey, "GOOGLE_"),
        ObjectStoreScheme::MicrosoftAzure => built!(MicrosoftAzureBuilder, AzureConfigKey, "AZURE_"),
        _ => return Err(format!("store.url '{url}' is not a store replication can use: give s3://, gs://, az:// or a folder")),
    };
    Ok((store, prefix, true))
}

/// The proxy and the extra certificate authority every other HTTP client in
/// Duckle is given (see `tls.rs`). The operating system's own trust store is
/// read by the client itself.
fn client_options() -> ClientOptions {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let mut c = ClientOptions::new();
    if let Some(proxy) = crate::tls::current_proxy() {
        c = c.with_proxy_url(proxy);
    }
    if let Some(pem) = std::env::var("DUCKLE_CA_CERT").ok().and_then(|p| std::fs::read(p).ok()) {
        for cert in object_store::Certificate::from_pem_bundle(&pem).unwrap_or_default() {
            c = c.with_root_certificate(cert);
        }
    }
    c
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::replication::state::now_rfc3339;
    use crate::replication::store::ManifestTable;

    fn folder(dir: &Path) -> StoreSpec {
        StoreSpec { url: dir.to_string_lossy().into_owned(), storage_options: Default::default() }
    }

    /// A batch stored as `store::write` leaves one: its file, then a manifest
    /// naming the file's digest. Returns the manifest's bytes.
    fn stored(ws: &Path, task: &str, seq: u64, body: &[u8]) -> Vec<u8> {
        let dir = store::batch_dir(ws, task, seq);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("t0.parquet"), body).unwrap();
        let m = Manifest {
            format: store::FORMAT,
            task: task.into(),
            seq,
            end_lsn: "0/10".into(),
            first_commit_ts: None,
            last_commit_ts: None,
            created_at: now_rfc3339(),
            tables: vec![ManifestTable {
                table: "public.t".into(),
                file: "t0.parquet".into(),
                rows: 1,
                sha256: store::sha256_hex(body),
                columns: vec![],
                key: vec![],
                counts: Default::default(),
            }],
        };
        let text = format!("{}\n", serde_json::to_string_pretty(&m).unwrap());
        std::fs::write(dir.join("manifest.json"), &text).unwrap();
        text.into_bytes()
    }

    fn files_under(dir: &Path) -> usize {
        std::fs::read_dir(dir)
            .map(|rd| {
                rd.filter_map(|e| e.ok())
                    .map(|e| if e.path().is_dir() { files_under(&e.path()) } else { 1 })
                    .sum()
            })
            .unwrap_or(0)
    }

    #[test]
    fn a_batch_put_in_the_store_arrives_whole_at_another_site() {
        let (here, there, shared) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let manifest = stored(here.path(), "t", 1, b"rows");
        let b = Bucket::open(&folder(shared.path()), "t").unwrap();
        b.upload(here.path(), "t", "g1", 1).unwrap();
        // Again, as after a pass that stopped before recording it.
        b.upload(here.path(), "t", "g1", 1).unwrap();
        assert!(b.download(there.path(), "t", "g1", 1).unwrap());
        let dir = store::batch_dir(there.path(), "t", 1);
        assert_eq!(std::fs::read(dir.join("t0.parquet")).unwrap(), b"rows");
        assert_eq!(std::fs::read(dir.join("manifest.json")).unwrap(), manifest);
        assert_eq!(store::list(there.path(), "t"), vec![1]);
        assert!(!b.download(there.path(), "t", "g1", 2).unwrap(), "the store has no batch 2");
        assert!(!b.download(there.path(), "t", "g2", 1).unwrap(), "nor batch 1 of another generation");
    }

    #[test]
    fn a_damaged_file_in_the_store_is_refused_and_leaves_nothing_behind() {
        let (here, there, shared) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        stored(here.path(), "t", 1, b"rows");
        let b = Bucket::open(&folder(shared.path()), "t").unwrap();
        b.upload(here.path(), "t", "g1", 1).unwrap();
        let object = shared.path().join("t/g1/changes/000000000001").join(format!("{}.parquet", store::sha256_hex(b"rows")));
        std::fs::write(&object, b"rowz").unwrap();
        let err = b.download(there.path(), "t", "g1", 1).unwrap_err();
        assert!(err.contains("does not match its manifest"), "{err}");
        assert!(store::list(there.path(), "t").is_empty());
        assert_eq!(files_under(&store::changes_dir(there.path(), "t")), 0, "no half-written batch is left");
    }

    #[test]
    fn a_second_runner_putting_the_same_batch_is_refused() {
        let (a, b, there, shared) =
            (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        stored(a.path(), "t", 1, b"from a");
        stored(b.path(), "t", 1, b"from b");
        let bucket = Bucket::open(&folder(shared.path()), "t").unwrap();
        bucket.upload(a.path(), "t", "g1", 1).unwrap();
        let err = bucket.upload(b.path(), "t", "g1", 1).unwrap_err();
        assert!(err.contains("another runner"), "{err}");
        bucket.download(there.path(), "t", "g1", 1).unwrap();
        assert_eq!(std::fs::read(store::batch_dir(there.path(), "t", 1).join("t0.parquet")).unwrap(), b"from a");
    }

    #[test]
    fn a_manifest_naming_a_file_outside_its_folder_is_refused() {
        let (there, shared) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let sha = store::sha256_hex(b"x");
        let batch = shared.path().join("t/g1/changes/000000000001");
        std::fs::create_dir_all(&batch).unwrap();
        std::fs::write(batch.join(format!("{sha}.parquet")), b"x").unwrap();
        let mut m: serde_json::Value = serde_json::from_slice(&stored(shared.path(), "t", 9, b"x")).unwrap();
        m["seq"] = 1.into();
        m["tables"][0]["file"] = "../evil.parquet".into();
        std::fs::write(batch.join("manifest.json"), serde_json::to_vec(&m).unwrap()).unwrap();
        let err = Bucket::open(&folder(shared.path()), "t").unwrap().download(there.path(), "t", "g1", 1).unwrap_err();
        assert!(err.contains("outside its folder"), "{err}");
        assert!(!store::changes_dir(there.path(), "t").join("evil.parquet").exists());
        assert!(store::list(there.path(), "t").is_empty());
    }

    #[test]
    fn pruning_keeps_what_a_target_still_needs_and_what_is_young() {
        let (here, there, shared) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let bucket = Bucket::open(&folder(shared.path()), "t").unwrap();
        for seq in 1..=3 {
            stored(here.path(), "t", seq, format!("batch {seq}").as_bytes());
            bucket.upload(here.path(), "t", "g1", seq).unwrap();
        }
        assert_eq!(bucket.prune("g1", 1, 3, 24).unwrap(), 1, "nothing is a day old");
        assert_eq!(bucket.prune("g1", 1, 2, 0).unwrap(), 3, "every target has 1 and 2, not 3");
        assert!(!bucket.download(there.path(), "t", "g1", 2).unwrap(), "batch 2 went");
        assert!(bucket.download(there.path(), "t", "g1", 3).unwrap(), "batch 3 stayed");

        // A reset begins generation g2: g1 goes, and so do the folders it emptied.
        let state = TargetState { applied_seq: 7, ..Default::default() };
        bucket.record_applied("far", &Applied { format: FORMAT, generation: "g2".into(), site: "eu".into(), state }).unwrap();
        bucket.drop_other_generations("g2").unwrap();
        assert!(!shared.path().join("t/g1").exists());
        assert_eq!(bucket.applied("far").unwrap().map(|a| a.state.applied_seq), Some(7), "progress is kept");
        bucket.remove_all().unwrap();
        assert_eq!(files_under(shared.path()), 0);
    }

    #[test]
    fn what_is_published_reads_back_and_another_format_is_refused() {
        let shared = tempfile::tempdir().unwrap();
        let bucket = Bucket::open(&folder(shared.path()), "t").unwrap();
        assert_eq!(bucket.published().unwrap(), None, "nothing published yet");
        let p = Published {
            format: FORMAT,
            task: "t".into(),
            generation: new_generation(),
            first_seq: 1,
            targets: vec!["far".into()],
            capture: CaptureState { last_seq: 4, ..Default::default() },
        };
        bucket.publish(&p).unwrap();
        assert_eq!(bucket.published().unwrap(), Some(p.clone()));
        // A folder is read whole however it is asked: its tags could miss a
        // change made in the same tick of the clock.
        let Pointer::Changed(read, tag) = bucket.published_since(None).unwrap() else { panic!("published") };
        assert_eq!((*read, tag.is_some()), (p.clone(), true));
        assert!(matches!(bucket.published_since(tag.as_deref()).unwrap(), Pointer::Changed(q, _) if *q == p));
        let later = serde_json::json!({ "format": FORMAT + 1, "task": "t", "generation": p.generation,
                                        "firstSeq": 1, "targets": [], "capture": {} });
        std::fs::write(shared.path().join("t/capture.json"), later.to_string()).unwrap();
        let err = bucket.published().unwrap_err();
        assert!(err.contains("run the same Duckle at every site"), "{err}");
    }

    #[test]
    fn an_option_the_store_does_not_take_is_refused_rather_than_dropped() {
        let spec = |url: &str, key: &str| StoreSpec {
            url: url.into(),
            storage_options: [(key.to_string(), serde_json::json!("x"))].into_iter().collect(),
        };
        assert!(Bucket::open(&spec("s3://bucket/prefix", "aws_region"), "t").is_ok(), "building it reaches nothing");
        let err = Bucket::open(&spec("s3://bucket/prefix", "aws_regoin"), "t").err().unwrap();
        assert!(err.contains("storageOptions.aws_regoin"), "{err}");
        let dir = tempfile::tempdir().unwrap();
        let err = Bucket::open(&spec(&dir.path().to_string_lossy(), "aws_region"), "t").err().unwrap();
        assert!(err.contains("a folder takes none"), "{err}");
    }

    /// Against a real S3 API when DUCKLE_REPLICATION_TEST_STORE names a bucket
    /// (s3://bucket/prefix, its credentials in AWS_* as the AWS tools read
    /// them): only there does writing where nothing is go through the S3
    /// condition a second runner is refused by.
    #[test]
    fn an_s3_store_keeps_one_writer_and_prunes() {
        let Some(url) = std::env::var("DUCKLE_REPLICATION_TEST_STORE").ok().filter(|u| u.starts_with("s3://")) else {
            eprintln!("skipping: set DUCKLE_REPLICATION_TEST_STORE=s3://bucket/prefix and AWS_* to run");
            return;
        };
        let task = format!("t{}", &uuid::Uuid::new_v4().simple().to_string()[..12]);
        let (a, b, there) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let bucket = Bucket::open(&StoreSpec { url, storage_options: Default::default() }, &task).unwrap();
        stored(a.path(), &task, 1, b"from a");
        stored(b.path(), &task, 1, b"from b");
        bucket.upload(a.path(), &task, "g1", 1).unwrap();
        bucket.upload(a.path(), &task, "g1", 1).unwrap();
        let err = bucket.upload(b.path(), &task, "g1", 1).unwrap_err();
        assert!(err.contains("another runner"), "{err}");
        assert!(bucket.download(there.path(), &task, "g1", 1).unwrap());
        assert_eq!(std::fs::read(store::batch_dir(there.path(), &task, 1).join("t0.parquet")).unwrap(), b"from a");
        assert_eq!(bucket.prune("g1", 1, 1, 0).unwrap(), 2);
        let p = Published {
            format: FORMAT,
            task: task.clone(),
            generation: "g1".into(),
            first_seq: 2,
            targets: vec!["far".into()],
            capture: CaptureState { last_seq: 1, ..Default::default() },
        };
        bucket.publish(&p).unwrap();
        let Pointer::Changed(read, Some(tag)) = bucket.published_since(None).unwrap() else { panic!("published, with a tag") };
        assert_eq!(*read, p);
        assert!(matches!(bucket.published_since(Some(&tag)).unwrap(), Pointer::Unchanged), "not read again unchanged");
        let later = Published { capture: CaptureState { last_seq: 2, ..Default::default() }, ..p };
        bucket.publish(&later).unwrap();
        assert!(matches!(bucket.published_since(Some(&tag)).unwrap(), Pointer::Changed(q, _) if *q == later));
        assert!(!bucket.download(tempfile::tempdir().unwrap().path(), &task, "g1", 1).unwrap());
        bucket.remove_all().unwrap();
        assert_eq!(bucket.published().unwrap(), None);
    }
}
