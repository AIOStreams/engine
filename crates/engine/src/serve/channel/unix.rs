//! A Unix socket, with passed sockets as SCM_RIGHTS descriptors.

use std::io;
use std::net::TcpStream;
use std::os::fd::{FromRawFd, RawFd};

pub struct Channel {
    fd: RawFd,
}

#[cfg(any(target_os = "linux", target_os = "android"))]
const RECV_FLAGS: libc::c_int = libc::MSG_CMSG_CLOEXEC;
#[cfg(not(any(target_os = "linux", target_os = "android")))]
const RECV_FLAGS: libc::c_int = 0;

impl Channel {
    pub fn open(fd: RawFd) -> io::Result<Channel> {
        blocking(fd)?;
        Ok(Channel { fd })
    }

    /// Some bytes and the sockets sent with them; `None` once the parent closed it.
    pub fn recv(&self) -> io::Result<Option<(Vec<u8>, Vec<TcpStream>)>> {
        let mut buf = vec![0u8; 64 << 10];
        let mut control = [0u64; 64];
        loop {
            let mut iov = libc::iovec {
                iov_base: buf.as_mut_ptr().cast(),
                iov_len: buf.len(),
            };
            // SAFETY: the message points at `iov` and `control`, which outlive the call.
            let (n, msg) = unsafe {
                let mut msg: libc::msghdr = std::mem::zeroed();
                msg.msg_iov = &mut iov;
                msg.msg_iovlen = 1;
                msg.msg_control = control.as_mut_ptr().cast();
                msg.msg_controllen = size_of_val(&control) as _;
                (libc::recvmsg(self.fd, &mut msg, RECV_FLAGS), msg)
            };
            if n < 0 {
                let e = io::Error::last_os_error();
                if e.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                return Err(e);
            }
            if n == 0 {
                return Ok(None);
            }
            let mut sockets = Vec::new();
            // SAFETY: the control headers are the ones recvmsg just wrote into `msg`.
            unsafe {
                let mut cmsg = libc::CMSG_FIRSTHDR(&msg);
                while !cmsg.is_null() {
                    if (*cmsg).cmsg_level == libc::SOL_SOCKET && (*cmsg).cmsg_type == libc::SCM_RIGHTS {
                        let data = libc::CMSG_DATA(cmsg).cast::<RawFd>();
                        let count = ((*cmsg).cmsg_len as usize - libc::CMSG_LEN(0) as usize) / size_of::<RawFd>();
                        for i in 0..count {
                            let fd = data.add(i).read_unaligned();
                            // libuv made it non-blocking, and the flag travels with the socket.
                            blocking(fd)?;
                            sockets.push(TcpStream::from_raw_fd(fd));
                        }
                    }
                    cmsg = libc::CMSG_NXTHDR(&msg, cmsg);
                }
            }
            buf.truncate(n as usize);
            return Ok(Some((buf, sockets)));
        }
    }

    pub fn send(&self, mut bytes: &[u8]) -> io::Result<()> {
        while !bytes.is_empty() {
            // SAFETY: writes from a live slice.
            let n = unsafe { libc::write(self.fd, bytes.as_ptr().cast(), bytes.len()) };
            if n < 0 {
                let e = io::Error::last_os_error();
                if e.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                return Err(e);
            }
            bytes = &bytes[n as usize..];
        }
        Ok(())
    }
}

fn blocking(fd: RawFd) -> io::Result<()> {
    // SAFETY: flags of a descriptor this process holds.
    let ok = unsafe {
        let flags = libc::fcntl(fd, libc::F_GETFL);
        flags >= 0 && libc::fcntl(fd, libc::F_SETFL, flags & !libc::O_NONBLOCK) >= 0
    };
    if ok { Ok(()) } else { Err(io::Error::last_os_error()) }
}
