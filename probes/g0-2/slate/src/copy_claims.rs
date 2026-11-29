//! Persistent at-most-once dispatch claims; this is not a cleanup barrier.
use crate::mutation_journal::trusted_directory;
use sha2::{Digest, Sha256};
use std::{
    fs::File,
    io::{self, Write},
    os::unix::fs::{MetadataExt, PermissionsExt},
    path::{Path, PathBuf},
};

pub(crate) struct CopyClaims {
    directory: File,
    directory_path: PathBuf,
}

impl CopyClaims {
    pub(crate) fn open(
        directory: &Path,
        run: uuid::Uuid,
        binding: Option<(u64, u64)>,
    ) -> io::Result<Self> {
        if directory.file_name().and_then(|name| name.to_str()) != Some(run.to_string().as_str()) {
            return Err(io::Error::other("claim directory must be named by run ID"));
        }
        let file = trusted_directory(directory)?;
        let metadata = file.metadata()?;
        if binding.is_some_and(|expected| expected != (metadata.dev(), metadata.ino())) {
            return Err(io::Error::other(
                "claim directory identity differs from grant",
            ));
        }
        Ok(Self {
            directory: file,
            directory_path: directory.to_owned(),
        })
    }

    fn verify_binding(&self) -> io::Result<()> {
        let current = trusted_directory(&self.directory_path)?;
        let expected = self.directory.metadata()?;
        let actual = current.metadata()?;
        if (expected.dev(), expected.ino()) != (actual.dev(), actual.ino()) {
            return Err(io::Error::other("claim directory changed"));
        }
        Ok(())
    }

    /// A collision, prior claim or any I/O error blocks dispatch permanently.
    pub(crate) fn claim(
        &self,
        account: &str,
        container: &str,
        destination: &str,
    ) -> io::Result<()> {
        use rustix::fs::{openat, Mode, OFlags};
        self.verify_binding()?;
        let digest = format!(
            "{:x}",
            Sha256::digest(format!("{account}\n{container}\n{destination}").as_bytes())
        );
        // 4096 slots bound disk use; collisions conservatively block an operation.
        let name = format!("{}.claim", &digest[..3]);
        let mut file = File::from(openat(
            &self.directory,
            name.as_str(),
            OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::RUSR | Mode::WUSR,
        )?);
        file.write_all(digest.as_bytes())?;
        file.sync_all()?;
        self.directory.sync_all()?;
        self.verify_binding()?;
        let observed = File::from(openat(
            &self.directory,
            name.as_str(),
            OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        )?);
        let expected = file.metadata()?;
        let actual = observed.metadata()?;
        if !expected.is_file()
            || expected.nlink() != 1
            || expected.uid() != rustix::process::geteuid().as_raw()
            || expected.permissions().mode() & 0o077 != 0
            || (expected.dev(), expected.ino()) != (actual.dev(), actual.ino())
        {
            return Err(io::Error::other("claim binding changed"));
        }
        Ok(())
    }
}
