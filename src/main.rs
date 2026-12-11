use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::task::{Context, Poll, Wake, Waker};
use std::thread;
use std::time::{Duration, Instant};

static START: OnceLock<Instant> = OnceLock::new();
static NEXT_ID: AtomicUsize = AtomicUsize::new(0);

fn log(who: &str, msg: &str) {
    let elapsed = START.get_or_init(Instant::now).elapsed();
    println!(
        "[{:>8.3}ms][{:?}][{}] {}",
        elapsed.as_secs_f64() * 1000.0,
        thread::current().id(),
        who,
        msg
    );
}

struct SharedState {
    completed: bool,
    waker: Option<Waker>,
}

pub struct TimerFuture {
    id: usize,
    shared_state: Arc<Mutex<SharedState>>,
}

impl TimerFuture {
    pub fn new(duration: Duration) -> Self {
        let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        log(
            "timer",
            &format!("создаю TimerFuture #{} ({:?}).", id, duration),
        );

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
                log(
                    "timer",
                    &format!("#{}: completed = true, бужу run через waker", id),
                );

                drop(state);
                waker.wake();
            } else {
                log(
                    "timer",
                    &format!("#{}: completed = true, waker'а ещё нет", id),
                );
            }
        });

        TimerFuture { id, shared_state }
    }
}

impl Future for TimerFuture {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut state = self.shared_state.lock().unwrap();

        if state.completed {
            log("timer", &format!("#{}: poll - Ready", self.id));
            Poll::Ready(())
        } else {
            log(
                "timer",
                &format!("#{}: poll - Pending (сохранил Waker)", self.id),
            );
            state.waker = Some(cx.waker().clone());
            Poll::Pending
        }
    }
}

struct Task {
    id: usize,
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
        log(
            "wake",
            &format!("задача #{}: кладу в очередь и бужу run", self.id),
        );
        self.state.queue.lock().unwrap().push_back(self.clone());
        self.state.condvar.notify_one();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        log(
            "wake",
            &format!("задача #{}: кладу в очередь и бужу run (by_ref)", self.id),
        );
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
        let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        let task = Arc::new(Task {
            id,
            future: Mutex::new(Box::pin(future)),
            state: self.state.clone(),
        });

        *self.state.pending.lock().unwrap() += 1;
        self.state.queue.lock().unwrap().push_back(task);
        let pending = *self.state.pending.lock().unwrap();
        log(
            "spawn",
            &format!("задача #{} добавлена в очередь, pending = {}", id, pending),
        );
        self.state.condvar.notify_one();
    }

    pub fn run(&self) {
        loop {
            let task = {
                let mut q = self.state.queue.lock().unwrap();

                loop {
                    if let Some(t) = q.pop_front() {
                        log("run", &format!("взял задачу #{} из очереди", t.id));
                        break Some(t);
                    }

                    if *self.state.pending.lock().unwrap() == 0 {
                        log("run", "pending == 0, выхожу");
                        break None;
                    }

                    log("run", "очередь пуста, pending > 0 - засыпаю на condvar");
                    q = self.state.condvar.wait(q).unwrap();
                    log("run", "проснулся от condvar");
                }
            };

            let Some(task) = task else { return };

            let waker = Waker::from(task.clone());
            let mut cx = Context::from_waker(&waker);

            log("run", &format!("опрашиваю задачу #{}", task.id));

            let result = {
                let mut fut = task.future.lock().unwrap();
                fut.as_mut().poll(&mut cx)
            };

            log("run", &format!("задача #{} - {:?}", task.id, result));

            match result {
                Poll::Ready(()) => {
                    let mut p = self.state.pending.lock().unwrap();
                    *p -= 1;
                    log(
                        "run",
                        &format!("задача #{} завершена, pending = {}", task.id, *p),
                    );

                    if *p == 0 {
                        log("run", "pending == 0 - notify_all()");
                        self.state.condvar.notify_all();
                    }
                }
                Poll::Pending => {}
            }
        }
    }
}

fn main() {
    START.get_or_init(Instant::now);
    log("main", "старт");

    let executor = Executor::new();

    executor.spawn(async {
        log("task1", "старт задачи #1");
        TimerFuture::new(Duration::from_secs(1)).await;
        log("task1", "задача #1 завершена");
    });

    executor.spawn(async {
        log("task2", "старт задачи #2");
        TimerFuture::new(Duration::from_millis(500)).await;
        log("task2", "задача #2 завершена");
    });

    executor.run();

    log("main", "Дело сделано - расходимся!!!");
}
