# Custom Thread Pool — Курсовая работа

## Структура

```
src/main/java/
├── pool/
│   ├── CustomExecutor.java
│   ├── CustomThreadPool.java
│   ├── Worker.java
│   ├── PoolThreadFactory.java
│   ├── RejectedTaskHandler.java
│   ├── RejectedExecutionException.java
│   └── PoolLogger.java
└── demo/
    └── Main.java
```

## Запуск

Открыть папку `threadpool` в IntelliJ IDEA. Убедиться что `src/main/java` помечена как
Sources Root (правой кнопкой — Mark Directory as — Sources Root), открыть `demo/Main.java`
и нажать Run. Внешних зависимостей нет, только стандартная Java 17+.

---

## Как это работает

Каждый Worker владеет своей `LinkedBlockingQueue`. При поступлении задачи пул выбирает
воркер по Round-Robin, если его очередь полна — ищет наименее загруженный (Least-Loaded).
Если все очереди полны и потоков уже максимум — срабатывает политика отказа.

`minSpareThreads` — после каждого `execute` пул считает воркеров с пустой очередью,
если их меньше нужного минимума и лимит потоков не достигнут — запускает новый поток.

Воркеры за пределами `corePoolSize` завершаются сами если не получили задачу за
`keepAliveTime`. Core-воркеры ждут бесконечно.

## Политики отказа

| Политика | Поведение | Минус |
|---|---|---|
| CallerRuns (дефолт) | Задача выполняется в потоке вызывающего | Замедляет продюсера |
| Discard | Задача молча выбрасывается | Потеря без уведомления |
| Abort | Бросает исключение | Нужен try-catch на каждый submit |

CallerRuns выбран по умолчанию — задача не теряется и автоматически замедляет продюсера
при перегрузке, что даёт пулу время разгрести очередь.

---

## Анализ производительности

JDK `ThreadPoolExecutor` использует одну общую очередь — при большом числе потоков
за неё возникает конкуренция. Per-worker очереди эту проблему снимают, но добавляют
накладные расходы на лок при каждом `execute` (~10-20% overhead). Выигрыш заметен
при высоком темпе задач (от ~1000/с).

Оптимальные параметры для высокой нагрузки:

```java
CustomThreadPool pool = CustomThreadPool.builder()
    .corePoolSize(Runtime.getRuntime().availableProcessors())
    .maxPoolSize(Runtime.getRuntime().availableProcessors() * 2)
    .queueSize(50)
    .minSpareThreads(2)
    .keepAliveTime(30, TimeUnit.SECONDS)
    .build();
```

`corePoolSize` = числу CPU для CPU-bound задач, CPU*2-4 для IO-bound.
Большой `queueSize` снижает число отказов но увеличивает latency.
Короткий `keepAliveTime` приводит к частому пересозданию потоков при пульсирующей нагрузке.

Tomcat и Jetty используют одну общую очередь — им per-worker не нужен, потому что NIO-слой
уже разделяет IO и обработку и конкуренция за очередь там не узкое место.

## Логирование

```
[12:00:00.001] [ThreadFactory ] Creating new thread: MyPool-worker-1
[12:00:00.002] [Pool          ] Task accepted into queue #0: Task-1
[12:00:00.003] [Worker        ] MyPool-worker-1 executes Task-1
[12:00:03.005] [Worker        ] MyPool-worker-2 idle timeout, stopping.
[12:00:05.010] [Rejected      ] Task Task-9 was rejected due to overload!
```
