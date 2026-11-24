//! A named pipe carrying libuv's frames: a 16-byte header (flags, reserved, data length,
//! reserved), then a socket's `WSAPROTOCOL_INFOW` when flag 0x02 is set, then the data
//! when flag 0x01 is.

use std::io;
use std::net::TcpStream;
use std::os::windows::io::FromRawSocket;
use windows_sys::Win32::Foundation::{CloseHandle, ERROR_BROKEN_PIPE, HANDLE};
use windows_sys::Win32::Networking::WinSock::{
    FIONBIO, FROM_PROTOCOL_INFO, INVALID_SOCKET, WSA_FLAG_OVERLAPPED, WSADATA, WSAGetLastError,
    WSAPROTOCOL_INFOW, WSASocketW, WSAStartup, ioctlsocket,
};
use windows_sys::Win32::Storage::FileSystem::{ReadFile, WriteFile};
use windows_sys::Win32::System::IO::{GetOverlappedResult, OVERLAPPED};
use windows_sys::Win32::System::Threading::CreateEventW;

const HAS_DATA: u32 = 0x01;
const HAS_SOCKET: u32 = 0x02;
/// A `WSAPROTOCOL_INFOW` and the error libuv delays to the receiver.
const SOCKET_INFO: usize = 632;

unsafe extern "C" {
    fn _get_osfhandle(fd: i32) -> isize;
}

pub struct Channel {
    pipe: isize,
}

impl Channel {
    pub fn open(fd: i32) -> io::Result<Channel> {
        // SAFETY: a CRT descriptor inherited from the parent.
        let pipe = unsafe { _get_osfhandle(fd) };
        if pipe == -1 {
            return Err(io::Error::other("NODE_CHANNEL_FD is not open"));
        }
        let mut wsa: WSADATA = unsafe { std::mem::zeroed() };
        // SAFETY: plain Winsock start-up; it counts its callers.
        unsafe { WSAStartup(0x202, &mut wsa) };
        Ok(Channel { pipe })
    }

    /// One frame's bytes and socket; `None` once the parent closed the pipe.
    pub fn recv(&self) -> io::Result<Option<(Vec<u8>, Vec<TcpStream>)>> {
        let Some(header) = self.read_exact(16)? else { return Ok(None) };
        let flags = u32::from_le_bytes(header[0..4].try_into().unwrap());
        let length = u32::from_le_bytes(header[8..12].try_into().unwrap()) as usize;
        let mut sockets = Vec::new();
        if flags & HAS_SOCKET != 0 {
            let Some(xfer) = self.read_exact(SOCKET_INFO)? else { return Ok(None) };
            sockets.push(socket(&xfer)?);
        }
        let mut data = Vec::new();
        if flags & HAS_DATA != 0 {
            let Some(bytes) = self.read_exact(length)? else { return Ok(None) };
            data = bytes;
        }
        Ok(Some((data, sockets)))
    }

    pub fn send(&self, bytes: &[u8]) -> io::Result<()> {
        let mut frame = Vec::with_capacity(16 + bytes.len());
        frame.extend_from_slice(&HAS_DATA.to_le_bytes());
        frame.extend_from_slice(&0u32.to_le_bytes());
        frame.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
        frame.extend_from_slice(&0u32.to_le_bytes());
        frame.extend_from_slice(bytes);
        let mut at = 0;
        while at < frame.len() {
            match self.io(frame[at..].as_mut_ptr(), frame.len() - at, true)? {
                0 => return Err(io::ErrorKind::WriteZero.into()),
                n => at += n,
            }
        }
        Ok(())
    }

    fn read_exact(&self, len: usize) -> io::Result<Option<Vec<u8>>> {
        let mut buf = vec![0u8; len];
        let mut at = 0;
        while at < len {
            match self.io(buf[at..].as_mut_ptr(), len - at, false) {
                Ok(0) => return Ok(None),
                Ok(n) => at += n,
                Err(e) if e.raw_os_error() == Some(ERROR_BROKEN_PIPE as i32) => return Ok(None),
                Err(e) => return Err(e),
            }
        }
        Ok(Some(buf))
    }

    /// Overlapped I/O waited on, so a read pending on one thread never holds up a
    /// write from another.
    fn io(&self, buf: *mut u8, len: usize, write: bool) -> io::Result<usize> {
        let pipe = self.pipe as HANDLE;
        // SAFETY: `buf` holds `len` bytes for the whole call, which waits for the I/O.
        unsafe {
            let mut ov: OVERLAPPED = std::mem::zeroed();
            ov.hEvent = CreateEventW(std::ptr::null(), 1, 0, std::ptr::null());
            if ov.hEvent.is_null() {
                return Err(io::Error::last_os_error());
            }
            if write {
                WriteFile(pipe, buf, len as u32, std::ptr::null_mut(), &mut ov);
            } else {
                ReadFile(pipe, buf, len as u32, std::ptr::null_mut(), &mut ov);
            }
            let mut n = 0u32;
            let ok = GetOverlappedResult(pipe, &ov, &mut n, 1);
            let error = io::Error::last_os_error();
            CloseHandle(ov.hEvent);
            if ok == 0 { Err(error) } else { Ok(n as usize) }
        }
    }
}

/// The socket a frame passed, duplicated for this process by the sender.
fn socket(xfer: &[u8]) -> io::Result<TcpStream> {
    // SAFETY: the frame's first bytes are a WSAPROTOCOL_INFOW, copied into place.
    unsafe {
        let mut info: WSAPROTOCOL_INFOW = std::mem::zeroed();
        std::ptr::copy_nonoverlapping(xfer.as_ptr(), (&raw mut info).cast::<u8>(), size_of::<WSAPROTOCOL_INFOW>());
        let s = WSASocketW(FROM_PROTOCOL_INFO, FROM_PROTOCOL_INFO, FROM_PROTOCOL_INFO, &info, 0, WSA_FLAG_OVERLAPPED);
        if s == INVALID_SOCKET {
            return Err(io::Error::from_raw_os_error(WSAGetLastError()));
        }
        let mut blocking = 0u32;
        ioctlsocket(s, FIONBIO, &mut blocking);
        Ok(TcpStream::from_raw_socket(s as u64))
    }
}
