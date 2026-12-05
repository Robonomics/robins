///////////////////////////////////////////////////////////////////////////////
//
//  Copyright 2018-2026 Robonomics Network <research@robonomics.network>
//
//  Licensed under the Apache License, Version 2.0 (the "License");
//  you may not use this file except in compliance with the License.
//  You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.
//
///////////////////////////////////////////////////////////////////////////////
//! Loading and atomically creating private libp2p identities.
//!
//! Keys use libp2p's protobuf private-key encoding. Only regular Ed25519
//! key files with mode 0600 are accepted. The containing directory must already
//! exist and be protected against untrusted modification.

use anyhow::{bail, Context, Result};
use libp2p_identity::Keypair;
use std::fs::{File, OpenOptions};
use std::io::{Read, Write};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::Path;
use zeroize::Zeroizing;

/// Read a stable Ed25519 identity without following a final-component symlink.
pub fn load(path: &Path) -> Result<Keypair> {
    let mut file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
        .with_context(|| format!("opening identity {}", path.display()))?;
    let metadata = file.metadata()?;
    if !metadata.is_file() || metadata.permissions().mode() & 0o7777 != 0o600 {
        bail!(
            "identity {} must be a regular file with mode 0600",
            path.display()
        );
    }

    // The protobuf encoding of a libp2p Ed25519 key is small. A bound also
    // prevents an unexpected file from exhausting memory.
    let mut encoded = Zeroizing::new(Vec::new());
    Read::by_ref(&mut file)
        .take(1025)
        .read_to_end(&mut encoded)?;
    if encoded.len() > 1024 {
        bail!("identity {} is too large", path.display());
    }
    let key = Keypair::from_protobuf_encoding(&encoded)
        .with_context(|| format!("decoding identity {}", path.display()))?;
    key.clone()
        .try_into_ed25519()
        .map_err(|_| anyhow::anyhow!("identity {} is not Ed25519", path.display()))?;
    Ok(key)
}

/// Generate and atomically persist an Ed25519 key, refusing replacement unless
/// `force` is true. Returns the generated key only after the file is written.
pub fn generate(path: &Path, force: bool) -> Result<Keypair> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let key = Keypair::generate_ed25519();
    let encoded = Zeroizing::new(key.to_protobuf_encoding()?);
    let mut temp = tempfile::NamedTempFile::new_in(parent)
        .with_context(|| format!("creating identity in {}", parent.display()))?;
    temp.as_file()
        .set_permissions(std::fs::Permissions::from_mode(0o600))?;
    temp.write_all(&encoded)?;
    temp.as_file().sync_all()?;
    if force {
        temp.persist(path)
            .with_context(|| format!("replacing identity {}", path.display()))?;
    } else {
        temp.persist_noclobber(path)
            .with_context(|| format!("creating identity {} without overwriting", path.display()))?;
    }
    File::open(parent)?.sync_all()?;
    Ok(key)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::{symlink, PermissionsExt};

    #[test]
    fn identity_is_stable_and_replacement_requires_force() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("key");
        let first = generate(&path, false).unwrap().public().to_peer_id();
        assert_eq!(
            std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        assert_eq!(load(&path).unwrap().public().to_peer_id(), first);
        assert!(generate(&path, false).is_err());
        assert_eq!(load(&path).unwrap().public().to_peer_id(), first);
        let second = generate(&path, true).unwrap().public().to_peer_id();
        assert_ne!(first, second);
        assert_eq!(load(&path).unwrap().public().to_peer_id(), second);
    }

    #[test]
    fn rejects_insecure_files_symlinks_and_malformed_keys() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("key");
        generate(&path, false).unwrap();
        let link = dir.path().join("link");
        symlink(&path, &link).unwrap();
        assert!(load(&link).is_err());
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
        assert!(load(&path).is_err());
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        std::fs::write(&path, b"not a key").unwrap();
        assert!(load(&path).is_err());
    }
}
