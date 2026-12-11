# Учебный пример реализации асинхронного исполнителя (executor) на Rust без использования сторонних библиотек.

### Что демонстрируется
- Реализация трейта `Future` вручную (`TimerFuture`)
- Механизм `Waker` / `Context` для пробуждения задач
- Собственный `Executor` с очередью задач (`VecDeque`) и `Condvar` для парковки потока
- Кооперативная многозадачность: задачи выполняются в одном потоке, таймеры - в отдельных

### Как это работает
- `spawn` кладёт задачу в очередь и увеличивает счётчик `pending`.
- `run` забирает задачи из очереди и опрашивает их через `poll`.
- Если задача вернула `Pending`, её `Waker` сохраняется (например, в `TimerFuture`).
- По истечении времени таймер-поток ставит `completed = true` и вызывает `waker.wake()`, что возвращает задачу в очередь.
- Когда `pending == 0`, `run` завершается.

### Запуск

```Bash
cargo run
```

### Ожидаемый вывод (примерно)

```Bash
[   0.000ms][ThreadId(1)][main] старт
[   0.330ms][ThreadId(1)][spawn] задача #0 добавлена в очередь, pending = 1
[   0.343ms][ThreadId(1)][spawn] задача #1 добавлена в очередь, pending = 2
[   0.351ms][ThreadId(1)][run] взял задачу #0 из очереди
[   0.357ms][ThreadId(1)][run] опрашиваю задачу #0
[   0.362ms][ThreadId(1)][task1] старт задачи #1
[   0.368ms][ThreadId(1)][timer] создаю TimerFuture #2 (1s).
[   0.412ms][ThreadId(1)][timer] #2: poll - Pending (сохранил Waker)
[   0.422ms][ThreadId(1)][run] задача #0 - Pending
[   0.427ms][ThreadId(1)][run] взял задачу #1 из очереди
[   0.433ms][ThreadId(1)][run] опрашиваю задачу #1
[   0.438ms][ThreadId(1)][task2] старт задачи #2
[   0.445ms][ThreadId(1)][timer] создаю TimerFuture #3 (500ms).
[   0.476ms][ThreadId(1)][timer] #3: poll - Pending (сохранил Waker)
[   0.485ms][ThreadId(1)][run] задача #1 - Pending
[   0.491ms][ThreadId(1)][run] очередь пуста, pending > 0 - засыпаю на condvar
[ 505.594ms][ThreadId(3)][timer] #3: completed = true, бужу run через waker
[ 505.773ms][ThreadId(3)][wake] задача #1: кладу в очередь и бужу run
[ 506.115ms][ThreadId(1)][run] проснулся от condvar
[ 506.141ms][ThreadId(1)][run] взял задачу #1 из очереди
[ 506.159ms][ThreadId(1)][run] опрашиваю задачу #1
[ 506.176ms][ThreadId(1)][timer] #3: poll - Ready
[ 506.191ms][ThreadId(1)][task2] задача #2 завершена
[ 506.204ms][ThreadId(1)][run] задача #1 - Ready(())
[ 506.215ms][ThreadId(1)][run] задача #1 завершена, pending = 1
[ 506.230ms][ThreadId(1)][run] очередь пуста, pending > 0 - засыпаю на condvar
[1005.586ms][ThreadId(2)][timer] #2: completed = true, бужу run через waker
[1005.730ms][ThreadId(2)][wake] задача #0: кладу в очередь и бужу run
[1005.933ms][ThreadId(1)][run] проснулся от condvar
[1005.955ms][ThreadId(1)][run] взял задачу #0 из очереди
[1005.968ms][ThreadId(1)][run] опрашиваю задачу #0
[1005.983ms][ThreadId(1)][timer] #2: poll - Ready
[1005.996ms][ThreadId(1)][task1] задача #1 завершена
[1006.009ms][ThreadId(1)][run] задача #0 - Ready(())
[1006.020ms][ThreadId(1)][run] задача #0 завершена, pending = 0
[1006.030ms][ThreadId(1)][run] pending == 0 - notify_all()
[1006.044ms][ThreadId(1)][run] pending == 0, выхожу
Последний аккорд
[1006.062ms][ThreadId(1)][main] Дело сделано - расходимся!!!
```

### Ключевые типы

| Тип | Назначение |
| ---- | ---- |
| **TimerFuture**	| `Future`, завершающийся по таймеру |
| **Task**	| Обёртка над `future` + реализация `Wake` |
| **Executor** |	Очередь задач и цикл `run` |
| **ExecutorState** |	Разделяемое состояние: очередь, `condvar`, счётчик |
