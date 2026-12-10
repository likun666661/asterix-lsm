use std::path::Path;
use std::sync::Arc;

use lsm_engine::schemaless::{
    BlobStore, CloudReadOptions, ComponentSnapshot, LiveComponentStack, MowRunLayout,
    NvmeCachePolicy, NvmeColumnCache, SnapshotStore, Table, extract_meta_bundle,
    filter_sidecar_path, inverted_sidecar_path, load_mow_bitmaps_from_bytes, serialize_mow_bitmaps,
};
use lsm_engine::{BlockCache, Error, Result};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CloudManifest {
    pub generation: usize,
    pub base_key: String,
    /// Immutable run keys ordered oldest to newest, after the base.
    pub run_keys: Vec<String>,
    /// AMAX object keys with an accompanying `<key>.inv`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub inverted_keys: Vec<String>,
    /// Optional filter object keys for the base and immutable runs.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub filter_keys: Vec<String>,
    pub mow_bmap_key: Option<String>,
    pub expected_live_docs: usize,
}

fn decode_manifest(bytes: &[u8]) -> Result<CloudManifest> {
    serde_json::from_slice(bytes)
        .map_err(|error| Error::Corruption(format!("cloud manifest JSON: {error}")))
}

fn run_id(key: &str) -> Result<(usize, u8)> {
    let invalid = || Error::Corruption(format!("invalid cloud run key: {key}"));
    let name = key.rsplit('/').next().unwrap();
    let (level, generation) = name
        .strip_suffix(".amax")
        .and_then(|stem| stem.split_once('-'))
        .ok_or_else(invalid)?;
    let level = match level {
        "l0" => 0,
        "l1" => 1,
        _ => return Err(invalid()),
    };
    let generation = generation.parse().map_err(|_| invalid())?;
    Ok((generation, level))
}

fn layout<'a>(runs: &[String], tables: &'a [Arc<Table>]) -> Result<Vec<MowRunLayout<'a>>> {
    let mut entries = vec![(0, 0, tables[0].as_ref())];
    for (key, table) in runs.iter().zip(&tables[1..]) {
        let (generation, level) = run_id(key)?;
        if generation <= entries.last().unwrap().0 || (level == 1 && entries.len() != 1) {
            return Err(Error::Corruption("unordered cloud runs".into()));
        }
        entries.push((generation, level, table.as_ref()));
    }
    Ok(entries)
}

fn object_key(prefix: &str, name: &str) -> String {
    if prefix.is_empty() {
        name.to_owned()
    } else {
        format!("{prefix}/{name}")
    }
}

/// Single writer for a prefix. Keep the supplied base and writer store
/// associated with that prefix for its lifetime. Objects referenced by older
/// manifests are retained so readers can finish queries pinned to them.
pub struct CloudSnapshotPublisher {
    store: Arc<dyn BlobStore>,
    prefix: String,
    published: Option<CloudManifest>,
}

impl CloudSnapshotPublisher {
    pub fn new(store: Arc<dyn BlobStore>, prefix: impl Into<String>) -> Self {
        Self {
            store,
            prefix: prefix.into(),
            published: None,
        }
    }

    pub fn publish(&mut self, base: &Path, writer: &SnapshotStore) -> Result<CloudManifest> {
        let manifest_key = object_key(&self.prefix, "manifest.json");
        if self.published.is_none() {
            self.published = match self.store.get(&manifest_key) {
                Ok(bytes) => Some(decode_manifest(&bytes)?),
                Err(Error::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => None,
                Err(error) => return Err(error),
            };
        }

        let manifest = writer.with_settled_snapshot(|snapshot, paths| {
            let bitmaps = snapshot.mow_bitmaps.as_ref().ok_or(Error::InvalidConfig(
                "cloud publisher requires a MOW snapshot",
            ))?;
            if base.metadata()?.len() != snapshot.tables[0].file_bytes() {
                return Err(Error::InvalidConfig(
                    "cloud base does not match the MOW snapshot",
                ));
            }
            let base_key = object_key(&self.prefix, "base.amax");
            let run_keys: Vec<_> = paths
                .iter()
                .map(|path| object_key(&self.prefix, path.file_name().unwrap().to_str().unwrap()))
                .collect();
            let generation = snapshot.generation;
            let entries = layout(&run_keys, &snapshot.tables)?;
            let compacted = entries
                .get(1)
                .filter(|entry| entry.1 == 1)
                .map_or(0, |entry| entry.0);
            // L0 -> L1 can change the checkpoint at the same commit number.
            let bitmap_key = object_key(
                &self.prefix,
                &format!("layout-{compacted}/mow-{generation}.bmap"),
            );
            let inverted_keys = std::iter::once(&base_key)
                .chain(&run_keys)
                .zip(&snapshot.tables)
                .filter(|(_, table)| table.inverted().is_some())
                .map(|(key, _)| key.clone())
                .collect();
            let filter_keys = std::iter::once(&base_key)
                .chain(&run_keys)
                .zip(&snapshot.tables)
                .filter(|(_, table)| table.has_leaf_filters())
                .map(|(key, _)| format!("{key}.flt"))
                .collect();
            let manifest = CloudManifest {
                generation,
                base_key,
                run_keys,
                inverted_keys,
                filter_keys,
                mow_bmap_key: Some(bitmap_key.clone()),
                expected_live_docs: snapshot.with_stack(|stack| stack.live_row_count())?,
            };
            if let Some(previous) = &self.published {
                if generation < previous.generation {
                    return Err(Error::InvalidConfig(
                        "cloud snapshot generation moved backwards",
                    ));
                }
                if previous == &manifest {
                    return Ok(manifest);
                }
            }

            let files = std::iter::once((&manifest.base_key, base)).chain(
                manifest
                    .run_keys
                    .iter()
                    .zip(paths.iter().map(|path| path.as_path())),
            );
            for (key, path) in files {
                let previous = self.published.as_ref();
                if !previous.is_some_and(|previous| {
                    previous.base_key == *key || previous.run_keys.contains(key)
                }) {
                    let meta = extract_meta_bundle(path)?;
                    self.store.put_file(key, path)?;
                    self.store.put(&format!("{key}.meta"), &meta)?;
                }
                if manifest.inverted_keys.contains(key)
                    && !previous.is_some_and(|previous| previous.inverted_keys.contains(key))
                {
                    self.store
                        .put_file(&format!("{key}.inv"), &inverted_sidecar_path(path))?;
                }
                let filter_key = format!("{key}.flt");
                if manifest.filter_keys.contains(&filter_key)
                    && !previous.is_some_and(|previous| previous.filter_keys.contains(&filter_key))
                {
                    self.store
                        .put_file(&filter_key, &filter_sidecar_path(path))?;
                }
            }
            let bitmap = serialize_mow_bitmaps(generation, &entries, bitmaps)?;
            self.store.put(&bitmap_key, &bitmap)?;
            let bytes = serde_json::to_vec(&manifest).map_err(std::io::Error::other)?;
            self.store.put(&manifest_key, &bytes)?;
            Ok(manifest)
        })?;
        self.published = Some(manifest.clone());
        Ok(manifest)
    }
}

struct ReaderState {
    manifest: CloudManifest,
    snapshot: Arc<ComponentSnapshot>,
}

/// An independently restartable query node with private RAM and disk caches.
pub struct CloudSnapshotReader {
    origin: Arc<dyn BlobStore>,
    prefix: String,
    ram: Arc<BlockCache>,
    nvme: Arc<NvmeColumnCache>,
    options: CloudReadOptions,
    live: Arc<LiveComponentStack>,
    state: Mutex<Option<ReaderState>>,
}

impl CloudSnapshotReader {
    pub fn new(
        origin: Arc<dyn BlobStore>,
        prefix: impl Into<String>,
        ram_bytes: usize,
        nvme_dir: impl AsRef<Path>,
        nvme_bytes: usize,
        policy: NvmeCachePolicy,
        options: CloudReadOptions,
    ) -> Result<Self> {
        Ok(Self {
            nvme: Arc::new(NvmeColumnCache::new(
                origin.clone(),
                nvme_dir,
                nvme_bytes,
                policy,
            )?),
            origin,
            prefix: prefix.into(),
            ram: Arc::new(BlockCache::new(ram_bytes, 8)),
            options,
            live: Arc::new(LiveComponentStack::new(Arc::new(ComponentSnapshot {
                generation: 0,
                mem: None,
                tables: Vec::new(),
                mow_bitmaps: None,
            }))),
            state: Mutex::new(None),
        })
    }

    pub fn live(&self) -> Arc<LiveComponentStack> {
        self.live.clone()
    }

    pub fn nvme(&self) -> &NvmeColumnCache {
        &self.nvme
    }

    /// The manifest always comes from the origin. Return the refreshed
    /// manifest only after all immutable objects have been validated and the
    /// live snapshot can be swapped atomically.
    pub fn refresh(&self) -> Result<CloudManifest> {
        let mut state = self.state.lock();
        let bytes = self
            .origin
            .get(&object_key(&self.prefix, "manifest.json"))?;
        let manifest = decode_manifest(&bytes)?;
        if let Some(current) = state.as_ref() {
            if current.manifest == manifest {
                return Ok(manifest);
            }
            if current.manifest.generation > manifest.generation {
                return Err(Error::Corruption(
                    "cloud manifest generation moved backwards".into(),
                ));
            }
        }
        let mut tables = Vec::new();
        for key in std::iter::once(&manifest.base_key).chain(&manifest.run_keys) {
            let load_inverted = self.options.load_inverted && manifest.inverted_keys.contains(key);
            let load_leaf_filters = self.options.load_leaf_filters
                && manifest.filter_keys.contains(&format!("{key}.flt"));
            let reused = state.as_ref().and_then(|current| {
                std::iter::once(&current.manifest.base_key)
                    .chain(&current.manifest.run_keys)
                    .zip(&current.snapshot.tables)
                    .find_map(|(old, table)| {
                        (old == key
                            && table.inverted().is_some() == load_inverted
                            && table.has_leaf_filters() == load_leaf_filters)
                            .then(|| table.clone())
                    })
            });
            let table = match reused {
                Some(table) => table,
                None => Arc::new(Table::open_blob(
                    self.nvme.clone(),
                    key,
                    Some(self.ram.clone()),
                    CloudReadOptions {
                        load_inverted,
                        load_leaf_filters,
                        ..self.options
                    },
                )?),
            };
            if load_inverted && table.inverted().is_none() {
                return Err(Error::Corruption(format!(
                    "missing cloud inverted sidecar for {key}"
                )));
            }
            if load_leaf_filters && !table.has_leaf_filters() {
                return Err(Error::Corruption(format!(
                    "missing cloud leaf filter sidecar for {key}"
                )));
            }
            tables.push(table);
        }
        let layout = layout(&manifest.run_keys, &tables)?;
        if layout.last().unwrap().0 != manifest.generation {
            return Err(Error::Corruption(
                "cloud manifest generation does not match its runs".into(),
            ));
        }
        let mow_bitmaps = manifest
            .mow_bmap_key
            .as_ref()
            .map(|key| {
                let bytes = self.nvme.get(key)?;
                load_mow_bitmaps_from_bytes(&bytes, manifest.generation, &layout)
            })
            .transpose()?;
        let snapshot = Arc::new(ComponentSnapshot {
            generation: manifest.generation,
            mem: None,
            tables,
            mow_bitmaps,
        });
        if snapshot.with_stack(|stack| stack.live_row_count())? != manifest.expected_live_docs {
            return Err(Error::Corruption(
                "cloud manifest live document count".into(),
            ));
        }
        self.live.publish(snapshot.clone());
        *state = Some(ReaderState {
            manifest: manifest.clone(),
            snapshot,
        });
        Ok(manifest)
    }
}
