use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Condvar, Mutex};
use std::task::{Context, Poll, Wake, Waker};
use std::thread;
use std::time::Duration;

struct SharedState {
    completed: bool,
    waker: Option<Waker>,
}

pub struct TimerFuture {
    shared_state: Arc<Mutex<SharedState>>,
}

impl TimerFuture {
    pub fn new(duration: Duration) -> Self {
        let shared_state = Arc::new(Mutex::new(SharedState {
            completed: false,
            waker: None,
        }));

        let thread_shared_state = Arc::clone(&shared_state);
        thread::spawn(move || {
            thread::sleep(duration);

            let mut state = thread_shared_state.lock().unwrap();
            state.completed = true;

            if let Some(waker) = state.waker.take() {
                waker.wake();
            }
        });

        TimerFuture { shared_state }
    }
}

impl Future for TimerFuture {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut state = self.shared_state.lock().unwrap();

        if state.completed {
            Poll::Ready(())
        } else {
            state.waker = Some(cx.waker().clone());
            Poll::Pending
        }
    }
}

struct Task {
    future: Mutex<Pin<Box<dyn Future<Output = ()> + Send>>>,
    state: Arc<ExecutorState>,
}

struct ExecutorState {
    queue: Mutex<VecDeque<Arc<Task>>>,
    condvar: Condvar,
    pending: Mutex<usize>,
}

impl Wake for Task {
    fn wake(self: Arc<Self>) {
        self.state.queue.lock().unwrap().push_back(self.clone());
        self.state.condvar.notify_one();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.state.queue.lock().unwrap().push_back(self.clone());
        self.state.condvar.notify_one();
    }
}

pub struct Executor {
    state: Arc<ExecutorState>,
}

impl Default for Executor {
    fn default() -> Self {
        Self::new()
    }
}

impl Executor {
    pub fn new() -> Self {
        Executor {
            state: Arc::new(ExecutorState {
                queue: Mutex::new(VecDeque::new()),
                condvar: Condvar::new(),
                pending: Mutex::new(0),
            }),
        }
    }

    pub fn spawn(&self, future: impl Future<Output = ()> + Send + 'static) {
        let task = Arc::new(Task {
            future: Mutex::new(Box::pin(future)),
            state: self.state.clone(),
        });

        *self.state.pending.lock().unwrap() += 1;
        self.state.queue.lock().unwrap().push_back(task);
        self.state.condvar.notify_one();
    }

    pub fn run(&self) {
        loop {
            let task = {
                let mut q = self.state.queue.lock().unwrap();

                loop {
                    if let Some(t) = q.pop_front() {
                        break Some(t);
                    }

                    if *self.state.pending.lock().unwrap() == 0 {
                        break None;
                    }

                    q = self.state.condvar.wait(q).unwrap();
                }
            };

            let Some(task) = task else { return };

            let waker = Waker::from(task.clone());
            let mut cx = Context::from_waker(&waker);

            let result = {
                let mut fut = task.future.lock().unwrap();
                fut.as_mut().poll(&mut cx)
            };

            match result {
                Poll::Ready(()) => {
                    let mut p = self.state.pending.lock().unwrap();
                    *p -= 1;

                    if *p == 0 {
                        self.state.condvar.notify_all();
                    }
                }
                Poll::Pending => {}
            }
        }
    }
}

fn main() {
    let executor = Executor::new();

    executor.spawn(async {
        println!("first task start");
        TimerFuture::new(Duration::from_secs(1)).await;
        println!("first task done");
    });

    executor.spawn(async {
        println!("second task start");
        TimerFuture::new(Duration::from_millis(500)).await;
        println!("second task done");
    });

    executor.run();

    println!("all tasks done");
}
