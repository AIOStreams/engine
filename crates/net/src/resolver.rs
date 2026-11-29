use mio::Waker;
use std::net::{SocketAddr, ToSocketAddrs};
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, Mutex};
use std::thread;

const THREADS: usize = 2;

/// The system's resolver, on threads of its own so a slow lookup holds nothing up.
pub(crate) struct Resolver {
    jobs: Sender<(u64, String, u16)>,
    answers: Receiver<(u64, Result<Vec<SocketAddr>, String>)>,
}

impl Resolver {
    pub fn start(waker: Arc<Waker>) -> Resolver {
        let (jobs, queue) = channel::<(u64, String, u16)>();
        let (answer, answers) = channel();
        let queue = Arc::new(Mutex::new(queue));
        for i in 0..THREADS {
            let (queue, answer, waker) = (queue.clone(), answer.clone(), waker.clone());
            let _ = thread::Builder::new()
                .name(format!("net-resolve-{i}"))
                .spawn(move || {
                    while let Ok(Ok((id, host, port))) = queue.lock().map(|q| q.recv()) {
                        let addrs = (host.as_str(), port)
                            .to_socket_addrs()
                            .map(Iterator::collect)
                            .map_err(|e| e.to_string());
                        if answer.send((id, addrs)).is_err() {
                            return;
                        }
                        let _ = waker.wake();
                    }
                });
        }
        Resolver { jobs, answers }
    }

    pub fn look_up(&self, id: u64, host: String, port: u16) {
        let _ = self.jobs.send((id, host, port));
    }

    pub fn answers(&self) -> impl Iterator<Item = (u64, Result<Vec<SocketAddr>, String>)> + '_ {
        self.answers.try_iter()
    }
}
