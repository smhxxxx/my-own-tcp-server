use mio::{Events, Registry, Token};
use priority_queue::PriorityQueue;
use std::cmp::Reverse;
use std::collections::HashMap;
use std::ops::Deref;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::task::Waker;
use std::thread::JoinHandle;
use std::time::{self, Duration, Instant};
use std::{io, thread, usize};
use crate::runtime::net::{AsyncConnectionFuture, AsyncTcpStream};
use crate::runtime::task::{AsyncTask, Worker};

pub mod fs;
pub mod bridge;
pub mod net;
pub mod task;

const WAKE_TOKEN: Token = Token(usize::MAX);
pub(crate) static FIO_POOL: OnceLock<ThreadPool> = OnceLock::new();

pub trait AsyncProtocol: Send + Sync + 'static {
    fn handle_async_connection(&self, stream: AsyncTcpStream) -> AsyncConnectionFuture<'_, io::Result<usize>>;
}

pub(crate) struct ThreadPool {
    workers: Vec<Worker>,
    round: AtomicUsize,
}

impl ThreadPool {
    pub(crate) fn new() -> Self {
        Self {
            workers: Vec::new(),
            round: AtomicUsize::new(0),
        }
    }

    pub(crate) fn spawn_workers(&mut self, size: usize) {
        for _i in 0..size {
            self.workers.push(Worker::spawn());
        }
    }

    pub(crate) fn round_robin(&self, task: AsyncTask) {
        let round = self.round.fetch_add(1, Ordering::Relaxed) % self.workers.len();
        self.workers[round].task_queue.push(task);
    }
}

pub struct Reactor {
    event_queue: Mutex<Events>,
    poll: Mutex<mio::Poll>,
    poll_waker: mio::Waker,
    io_status: Mutex<IoStatus>,
    net_timeout: Option<Duration>,
}

struct IoStatus {
    wakers: HashMap<Token, Waker>,
    //net_deadlines: BTreeSet<(time::Instant, Token)>
    net_deadlines: PriorityQueue<Token, Reverse<time::Instant>>
}

impl Reactor {
    pub(crate) fn new() -> Self {
        let mio_poll = mio::Poll::new().unwrap();
        let mio_waker = mio::Waker::new(mio_poll.registry(), WAKE_TOKEN).unwrap();
        Self {
            event_queue: Mutex::new(Events::with_capacity(1024)),
            poll: Mutex::new(mio_poll),
            poll_waker: mio_waker,
            io_status: Mutex::new(IoStatus {
                wakers: HashMap::new(), net_deadlines: PriorityQueue::new()
            }),
            net_timeout: None,
        }
    }

    pub(crate) fn set_net_timeout(&mut self, read_timeout: Option<Duration>)
    {
        self.net_timeout = read_timeout
    }

    pub(crate) fn run(self: Arc<Self>) -> JoinHandle<()>
    {
        let reactor = Arc::clone(&self);
        thread::spawn(move || {
            let mut event_queue = reactor.event_queue.lock().unwrap();
            let mut expired:Vec<Waker> = Vec::new();

            let mut next_timeout: Option<Duration> = None;
            loop {
                let mut poll_guard = reactor.poll.lock().unwrap();
                if let Err(e) = poll_guard.poll(&mut event_queue, next_timeout) {
                    eprintln!("[Reactor Error] poll failed: {}", e);
                    continue;
                }
                drop(poll_guard);

                let mut io_status = reactor.io_status.lock().unwrap();
                // !!! 이벤트 알림와서 웨이커 깨우는동안 작업스레드 Pending 발생시 토큰:웨이커 저장 및 Pending 반환 지연
                // TODO 현재 이벤트루프 스레드에서 vtable에 락걸고 들어온 이벤트 iterate
                // => 이벤트 탐색하는동안 다른 워커스레드에서 delegate() 불가
                // => 요청수&i/o 많아지면 병목 가능성
                // => DashMap으로 변경?
                for event in event_queue.deref().iter() {
                    if let Some(waker) = io_status.wakers.remove(&event.token()) {
                        io_status.net_deadlines.remove(&event.token());
                        waker.wake();
                    }
                }

                // 만료된 작업 검사 및 다음 timeout(가장 가까운 만료시간 - 현재) 설정
                if let Some(_set_timeout) = self.net_timeout {
                    let now = Instant::now();
                    next_timeout = None;

                    while let Some((&token, &Reverse(deadline))) = io_status.net_deadlines.peek() {
                        if deadline > now {
                            next_timeout = Some(deadline - now);
                            break;
                        }
                        io_status.net_deadlines.pop();
                        if let Some(waker) = io_status.wakers.remove(&token) {
                            // 제거하려는 waker가 task의 유일한 소유자일 경우 task drop이 바로 일어남
                            // 테스크 내부의 AsyncTcpStream 이 함께 drop됨
                            // AsyncTcpStream 은 Drop 트레잇을 구현해 undelegate를 자동 호출함
                            // undelegate => io_status의 락을 중복 획득 시도
                            // => 데드락이 발생할 수 있으므로, expired 벡터에 저장 후 io_status 락 해제 뒤 clear()
                            expired.push(waker);
                        }
                    }
                }

                drop(io_status);
                expired.clear();
            }
        })
    }

    fn delegate(&self, token: Token, waker: Waker) {
        let mut io_status = self.io_status.lock().unwrap();
        io_status.wakers.insert(token, waker);

        // 네트워크 타임아웃 설정 존재시 만료시각 등록
        if let Some(timeout) = self.net_timeout {
            io_status.net_deadlines.push(
                token, Reverse(Instant::now() + timeout)
            );

            if io_status.net_deadlines.len() == 1 {
                let _ = self.poll_waker.wake();
            }
        }
    }

    fn undelegate(&self, token: Token) {
        let mut io_status = self.io_status.lock().unwrap();
        io_status.wakers.remove(&token);
        io_status.net_deadlines.remove(&token);
    }

    pub(crate) fn get_registry_clone(&self) -> Registry {
        let poll = self.poll.lock().unwrap();
        poll.registry().try_clone().unwrap()
    }
}
