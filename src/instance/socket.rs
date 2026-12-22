use rustix::fs::{Mode, OFlags};
use std::{
    fs::File,
    io,
    os::{
        fd::AsRawFd,
        unix::fs::{FileTypeExt, MetadataExt, PermissionsExt},
    },
    path::{Path, PathBuf},
};
use tokio::net::UnixStream;

pub struct PinnedSocket {
    file: File,
    inode: (u64, u64),
}

impl PinnedSocket {
    pub fn open(path: &Path) -> io::Result<Self> {
        let file = File::from(rustix::fs::open(
            path,
            OFlags::PATH | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        )?);

        let metadata = file.metadata()?;
        if !metadata.file_type().is_socket() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("{} is not a socket", path.display()),
            ));
        }

        Ok(Self {
            file,
            inode: (metadata.dev(), metadata.ino()),
        })
    }

    /// only valid while `self` is alive, the fd number is reused afterwards
    pub fn path(&self) -> PathBuf {
        PathBuf::from(format!("/proc/self/fd/{}", self.file.as_raw_fd()))
    }

    #[inline]
    pub fn is_same(&self, other: &Self) -> bool {
        self.inode == other.inode
    }
}

pub struct SocketLink {
    path: PathBuf,
    // dropped before the socket, a late reconnect must not reach a reused fd
    _dir: tempfile::TempDir,
    socket: PinnedSocket,
}

impl SocketLink {
    pub fn open(path: &Path) -> io::Result<Self> {
        Self::new(PinnedSocket::open(path)?, path)
    }

    pub fn new(socket: PinnedSocket, path: &Path) -> io::Result<Self> {
        let dir = tempfile::Builder::new()
            .permissions(std::fs::Permissions::from_mode(0o700))
            .tempdir()?;
        let link = dir.path().join(path.file_name().unwrap_or_default());
        std::os::unix::fs::symlink(socket.path(), &link)?;

        Ok(Self {
            path: link,
            _dir: dir,
            socket,
        })
    }

    #[inline]
    pub fn path(&self) -> &Path {
        &self.path
    }

    #[inline]
    pub fn socket(&self) -> &PinnedSocket {
        &self.socket
    }
}

pub async fn connect(path: &Path) -> io::Result<UnixStream> {
    let socket = PinnedSocket::open(path)?;

    UnixStream::connect(socket.path()).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::{
        fs::{PermissionsExt, symlink},
        net::{UnixListener, UnixStream as StdUnixStream},
    };

    fn listen(path: &Path) -> UnixListener {
        let listener = UnixListener::bind(path).unwrap();
        listener.set_nonblocking(true).unwrap();
        listener
    }

    fn assert_survives_swap(open: impl FnOnce(&Path) -> (Box<dyn std::any::Any>, PathBuf)) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db.sock");
        let decoy_path = dir.path().join("decoy.sock");
        let original = listen(&path);
        let decoy = listen(&decoy_path);

        let (_guard, pinned_path) = open(&path);
        std::fs::remove_file(&path).unwrap();
        symlink(&decoy_path, &path).unwrap();

        let _stream = StdUnixStream::connect(pinned_path).unwrap();
        assert!(original.accept().is_ok());
        assert!(decoy.accept().is_err());
    }

    // PinnedSocket

    #[test]
    fn pinned_socket_refuses_non_sockets() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("file");
        std::fs::write(&file, "").unwrap();

        assert!(PinnedSocket::open(&file).is_err());
        assert!(PinnedSocket::open(dir.path()).is_err());
    }

    #[test]
    fn pinned_socket_reaches_original_listener_after_swap() {
        assert_survives_swap(|path| {
            let socket = PinnedSocket::open(path).unwrap();
            let pinned_path = socket.path();
            (Box::new(socket), pinned_path)
        });
    }

    #[test]
    fn pinned_socket_is_same_detects_rebind() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db.sock");
        let _original = listen(&path);
        let first = PinnedSocket::open(&path).unwrap();
        assert!(first.is_same(&PinnedSocket::open(&path).unwrap()));

        std::fs::remove_file(&path).unwrap();
        let _rebound = listen(&path);
        assert!(!first.is_same(&PinnedSocket::open(&path).unwrap()));
    }

    // SocketLink

    #[test]
    fn socket_link_refuses_symlink() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db.sock");
        let link = dir.path().join("link.sock");
        let _listener = listen(&path);
        symlink(&path, &link).unwrap();

        assert!(SocketLink::open(&link).is_err());
    }

    #[test]
    fn socket_link_reaches_original_listener_after_swap() {
        assert_survives_swap(|path| {
            let link = SocketLink::open(path).unwrap();
            let link_path = link.path().to_path_buf();
            (Box::new(link), link_path)
        });
    }

    #[test]
    fn socket_link_is_private_and_removed_on_drop() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(".s.PGSQL.5432");
        let _listener = listen(&path);

        let link = SocketLink::open(&path).unwrap();
        let link_path = link.path().to_path_buf();
        let link_dir = link_path.parent().unwrap();
        assert_eq!(link_path.file_name(), path.file_name());
        assert_eq!(
            std::fs::metadata(link_dir).unwrap().permissions().mode() & 0o777,
            0o700
        );

        drop(link);
        assert!(std::fs::symlink_metadata(&link_path).is_err());
        assert!(!link_dir.exists());
    }

    // connect

    #[tokio::test]
    async fn connect_accepts_socket_but_refuses_symlink_to_it() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db.sock");
        let link = dir.path().join("link.sock");
        let _listener = listen(&path);
        symlink(&path, &link).unwrap();

        assert!(connect(&path).await.is_ok());
        assert!(connect(&link).await.is_err());
    }
}
