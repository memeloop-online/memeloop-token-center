use std::{io, path::Path};

async fn check_directory(directory: &Path) -> io::Result<()> {
    if !tokio::fs::symlink_metadata(directory).await?.is_dir() {
        return Err(io::Error::other("invalid terminal namespace directory"));
    }
    Ok(())
}

pub(crate) async fn read_directory(directory: &Path) -> io::Result<tokio::fs::ReadDir> {
    check_directory(directory).await?;
    tokio::fs::read_dir(directory).await
}

pub(crate) async fn read_copy(path: &Path, limit: u64) -> io::Result<Vec<u8>> {
    check_directory(
        path.parent()
            .ok_or_else(|| io::Error::other("missing namespace"))?,
    )
    .await?;
    let meta = tokio::fs::symlink_metadata(path).await?;
    if !meta.is_file() || meta.len() > limit {
        return Err(io::Error::other("invalid terminal receipt"));
    }
    tokio::fs::read(path).await
}
