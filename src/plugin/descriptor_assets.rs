//! Descriptor export reads executable assets through a pinned package directory.
use std::{
    fs::{self, File},
    io::Read,
    path::{Component, Path},
};

use rustix::{
    fd::{AsRawFd, OwnedFd},
    fs::{Mode, OFlags, ResolveFlags, fstat, open, openat2},
    io::Errno,
};

use crate::error::AppError;

pub(super) struct ExportAssetRoot(OwnedFd);

impl ExportAssetRoot {
    pub(super) fn try_open(root: &Path) -> Result<Option<Self>, AppError> {
        let fd = open_directory(root)?;
        let probe = || {
            openat2(
                &fd,
                ".",
                OFlags::PATH | OFlags::DIRECTORY | OFlags::CLOEXEC,
                Mode::empty(),
                ResolveFlags::BENEATH | ResolveFlags::NO_SYMLINKS,
            )
        };
        #[cfg(test)]
        let result = if test_hooks::take_unsupported_probe(root) {
            Err(Errno::NOSYS)
        } else {
            probe()
        };
        #[cfg(not(test))]
        let result = probe();
        match result {
            Ok(pinned) => Ok(Some(Self(pinned))),
            Err(Errno::NOSYS) => Ok(None),
            Err(_) => Err(AppError::Forbidden),
        }
    }

    pub(super) fn discovery_path(&self) -> std::path::PathBuf {
        descriptor_path(&self.0)
    }

    pub(super) fn stamp(&self, path: &Path) -> Result<DirectoryStamp, AppError> {
        DirectoryStamp::new(&self.0, path)
    }

    pub(super) fn package(&self, relative: &Path) -> Result<PackageAssets, AppError> {
        let relative = if relative.as_os_str().is_empty() {
            Path::new(".")
        } else {
            relative
        };
        openat2(
            &self.0,
            relative,
            OFlags::PATH | OFlags::DIRECTORY | OFlags::CLOEXEC,
            Mode::empty(),
            ResolveFlags::BENEATH | ResolveFlags::NO_SYMLINKS,
        )
        .map(PackageAssets)
        .map_err(|_| AppError::Forbidden)
    }
}

pub(super) struct PackageAssets(OwnedFd);

impl PackageAssets {
    pub(super) fn stamp(&self, path: &Path) -> Result<DirectoryStamp, AppError> {
        DirectoryStamp::new(&self.0, path)
    }

    #[cfg(feature = "experimental-plugin-revisions")]
    pub(super) fn read_install_receipt(
        &self,
        directory: &Path,
    ) -> Result<Option<Vec<u8>>, AppError> {
        self.read_optional(directory, ".mtc-oci-install.json", 16 * 1024)
    }

    pub(super) fn read_optional(
        &self,
        directory: &Path,
        name: &'static str,
        maximum: u64,
    ) -> Result<Option<Vec<u8>>, AppError> {
        match rustix::fs::statat(&self.0, name, rustix::fs::AtFlags::SYMLINK_NOFOLLOW) {
            Ok(_) => self.read(directory, name, maximum).map(Some),
            Err(Errno::NOENT) => Ok(None),
            Err(_) => Err(AppError::Forbidden),
        }
    }

    pub(super) fn read(
        &self,
        directory: &Path,
        child: &str,
        maximum: u64,
    ) -> Result<Vec<u8>, AppError> {
        let child = Path::new(child);
        if child.as_os_str().is_empty()
            || child.is_absolute()
            || child.components().any(|part| {
                matches!(
                    part,
                    Component::ParentDir | Component::Prefix(_) | Component::RootDir
                )
            })
        {
            return Err(AppError::Forbidden);
        }

        let fd = match self.open_asset(child, ResolveFlags::NO_MAGICLINKS) {
            Ok(fd) => fd,
            // BENEATH rejects absolute symlink targets even if the target is
            // inside the package. Preserve those targets by resolving names
            // first, then reopening strictly beneath the pinned directory.
            Err(Errno::XDEV) => {
                let package_path =
                    fs::read_link(descriptor_path(&self.0)).map_err(|_| AppError::Forbidden)?;
                if package_path != directory {
                    return Err(AppError::Forbidden);
                }
                let resolved =
                    fs::canonicalize(directory.join(child)).map_err(|_| AppError::Forbidden)?;
                self.open_canonical_target(directory, &resolved)?
            }
            Err(_) => return Err(AppError::Forbidden),
        };
        checked_read(File::from(fd), maximum)
    }

    fn open_canonical_target(
        &self,
        directory: &Path,
        resolved: &Path,
    ) -> Result<OwnedFd, AppError> {
        let relative = resolved
            .strip_prefix(directory)
            .map_err(|_| AppError::Forbidden)?;
        self.open_asset(relative, ResolveFlags::NO_SYMLINKS)
            .map_err(|_| AppError::Forbidden)
    }

    fn open_asset(&self, relative: &Path, resolve: ResolveFlags) -> Result<OwnedFd, Errno> {
        openat2(
            &self.0,
            relative,
            OFlags::RDONLY | OFlags::NONBLOCK | OFlags::CLOEXEC,
            Mode::empty(),
            ResolveFlags::BENEATH | resolve,
        )
    }
}

fn descriptor_path(fd: &OwnedFd) -> std::path::PathBuf {
    format!("/proc/self/fd/{}", fd.as_raw_fd()).into()
}

fn open_directory(path: &Path) -> Result<OwnedFd, AppError> {
    open(
        path,
        OFlags::PATH | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map_err(|_| AppError::Forbidden)
}

pub(super) struct DirectoryStamp {
    path: std::path::PathBuf,
    stat: rustix::fs::Stat,
}

impl DirectoryStamp {
    fn new(fd: &OwnedFd, path: &Path) -> Result<Self, AppError> {
        Ok(Self {
            path: path.to_owned(),
            stat: fstat(fd).map_err(|_| AppError::Forbidden)?,
        })
    }

    pub(super) fn verify(&self) -> Result<(), AppError> {
        let current = rustix::fs::lstat(&self.path).map_err(|_| AppError::Forbidden)?;
        if (
            self.stat.st_dev,
            self.stat.st_ino,
            self.stat.st_ctime,
            self.stat.st_ctime_nsec,
        ) != (
            current.st_dev,
            current.st_ino,
            current.st_ctime,
            current.st_ctime_nsec,
        ) {
            return Err(AppError::Forbidden);
        }
        Ok(())
    }
}

#[cfg(test)]
pub(super) mod test_hooks {
    use std::{
        collections::{BTreeMap, BTreeSet},
        path::{Path, PathBuf},
        sync::{LazyLock, Mutex},
    };

    type Hook = Box<dyn FnOnce() + Send>;
    static PATH_CHECKPOINTS: LazyLock<Mutex<BTreeMap<PathBuf, Hook>>> =
        LazyLock::new(|| Mutex::new(BTreeMap::new()));
    static UNSUPPORTED: Mutex<BTreeSet<PathBuf>> = Mutex::new(BTreeSet::new());

    #[cfg(feature = "experimental-plugin-revisions")]
    pub(crate) fn on_path_checkpoint(path: PathBuf, hook: impl FnOnce() + Send + 'static) {
        assert!(
            PATH_CHECKPOINTS
                .lock()
                .unwrap()
                .insert(path, Box::new(hook))
                .is_none()
        );
    }

    pub(crate) fn path_checkpoint(path: &Path) {
        let hook = PATH_CHECKPOINTS.lock().unwrap().remove(path);
        if let Some(hook) = hook {
            hook();
        }
    }

    #[cfg(feature = "experimental-plugin-revisions")]
    pub(crate) fn unsupported_probe(path: PathBuf) {
        assert!(UNSUPPORTED.lock().unwrap().insert(path));
    }

    pub(crate) fn take_unsupported_probe(path: &Path) -> bool {
        UNSUPPORTED.lock().unwrap().remove(path)
    }
}

fn checked_read(file: File, maximum: u64) -> Result<Vec<u8>, AppError> {
    let metadata = file.metadata().map_err(|_| AppError::Forbidden)?;
    if !metadata.is_file() || metadata.len() > maximum {
        return Err(AppError::Forbidden);
    }
    let mut bytes = Vec::new();
    file.take(maximum + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| AppError::Forbidden)?;
    if bytes.len() as u64 > maximum {
        return Err(AppError::Forbidden);
    }
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::symlink;

    #[test]
    fn descriptor_asset_links_must_stay_within_the_pinned_package() {
        let temp = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(temp.path()).unwrap();
        let directory = root.join("package");
        fs::create_dir(&directory).unwrap();
        fs::write(directory.join("asset"), b"asset").unwrap();
        fs::write(root.join("outside"), b"outside").unwrap();
        symlink("asset", directory.join("relative")).unwrap();
        symlink(directory.join("asset"), directory.join("absolute")).unwrap();
        symlink("../outside", directory.join("escape")).unwrap();
        symlink(root.join("outside"), directory.join("absolute-escape")).unwrap();

        let assets = ExportAssetRoot::try_open(&root)
            .unwrap()
            .unwrap()
            .package(Path::new("package"))
            .unwrap();
        for name in ["relative", "absolute"] {
            assert_eq!(assets.read(&directory, name, 5).unwrap(), b"asset");
        }
        for name in ["escape", "absolute-escape", "../outside"] {
            assert!(matches!(
                assets.read(&directory, name, 64),
                Err(AppError::Forbidden)
            ));
        }
        assert!(matches!(
            assets.read(&directory, "asset", 4),
            Err(AppError::Forbidden)
        ));
        fs::create_dir(directory.join("not-regular")).unwrap();
        assert!(matches!(
            assets.read(&directory, "not-regular", 64),
            Err(AppError::Forbidden)
        ));
    }

    #[cfg(feature = "experimental-plugin-revisions")]
    #[test]
    fn descriptor_asset_optional_receipt_rejects_present_broken_or_nonregular_entries() {
        let temp = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(temp.path()).unwrap();
        let assets = ExportAssetRoot::try_open(&root)
            .unwrap()
            .unwrap()
            .package(Path::new("."))
            .unwrap();
        let receipt = root.join(".mtc-oci-install.json");
        assert!(assets.read_install_receipt(&root).unwrap().is_none());
        symlink("missing-receipt", &receipt).unwrap();
        assert!(matches!(
            assets.read_install_receipt(&root),
            Err(AppError::Forbidden)
        ));
        fs::remove_file(&receipt).unwrap();
        fs::create_dir(&receipt).unwrap();
        assert!(matches!(
            assets.read_install_receipt(&root),
            Err(AppError::Forbidden)
        ));
    }

    #[test]
    fn descriptor_asset_rejects_symlink_swap_after_resolution_and_reads_only_open_fd() {
        let temp = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(temp.path()).unwrap();
        let directory = root.join("package");
        fs::create_dir(&directory).unwrap();
        let path = directory.join("asset");
        fs::write(&path, b"safe").unwrap();
        let outside = root.join("outside");
        fs::write(&outside, b"outside").unwrap();
        let assets = ExportAssetRoot::try_open(&root)
            .unwrap()
            .unwrap()
            .package(Path::new("package"))
            .unwrap();
        let canonical = fs::canonicalize(&path).unwrap();
        let fd = assets
            .open_canonical_target(&directory, &canonical)
            .unwrap();

        fs::remove_file(&path).unwrap();
        symlink(&outside, &path).unwrap();
        assert!(matches!(
            assets.open_canonical_target(&directory, &canonical),
            Err(AppError::Forbidden)
        ));
        assert!(matches!(
            assets.read(&directory, "asset", 64),
            Err(AppError::Forbidden)
        ));
        assert_eq!(checked_read(File::from(fd), 4).unwrap(), b"safe");

        // A directory swapped before opening is not accepted as a package.
        let moved = root.join("moved");
        fs::rename(&directory, &moved).unwrap();
        symlink(&moved, &directory).unwrap();
        let inventory = ExportAssetRoot::try_open(&root).unwrap().unwrap();
        assert!(matches!(
            inventory.package(Path::new("package")),
            Err(AppError::Forbidden)
        ));
    }
}
