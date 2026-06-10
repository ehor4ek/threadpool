# Реализация собственного Thread Pool в Java

## Структура проекта

```
src/main/java/
├── pool/
│   ├── CustomExecutor.java          # Интерфейс пула
│   ├── CustomThreadPool.java        # Основная реализация
│   ├── Worker.java                  # Рабочий поток
│   ├── PoolThreadFactory.java       # Фабрика потоков
│   ├── RejectedTaskHandler.java     # Интерфейс + политики отказа
│   ├── RejectedExecutionException.java
│   └── PoolLogger.java              # Утилита логирования
└── demo/
    └── Main.java                    # Демонстрационная программа
```

## Сборка и запуск

1. Открыть папку `threadpool` в IntelliJ IDEA («Open» или «Open as Project»).
2. Убедиться, что `src/main/java` помечена как Sources Root
   (правой кнопкой по папке — «Mark Directory as» — «Sources Root»).
3. Открыть `demo/Main.java` и нажать зелёную кнопку Run (или Shift+F10).

Внешних зависимостей нет, только стандартная Java (версия 17+).

---

## Архитектурные решения

### Распределение задач (Round-Robin + Least-Loaded)

Каждый Worker владеет своей `LinkedBlockingQueue`. При поступлении задачи `execute()` выбирает воркер по принципу Round-Robin через атомарный счётчик. Если очередь выбранного воркера заполнена, запускается обход всех воркеров для поиска наименее загруженного (Least-Loaded fallback). Если все очереди полны — задача считается отклонённой.

Преимущества per-worker очередей:
- нет единой точки конкуренции за общую очередь;
- каждый поток работает преимущественно в своей L1/L2 кеш-линии;
- в перспективе можно реализовать work-stealing (в данной работе не включено).

### minSpareThreads

После каждого вызова `execute()` пул считает число воркеров с пустой очередью. Если это число меньше `minSpareThreads` и общее количество потоков ещё не достигло `maxPoolSize` — запускается новый поток. Это упреждающее масштабирование, которое снижает latency при коротких всплесках нагрузки.

### Политики отказа

| Политика | Поведение | Плюсы | Минусы |
|---|---|---|---|
| CallerRuns (дефолт) | Задача выполняется в вызывающем потоке | Задача не теряется, даёт back-pressure | Замедляет продюсера |
| Discard | Задача молча отбрасывается | Продюсер не блокируется | Потеря задачи без уведомления |
| Abort | Бросает RejectedExecutionException | Явная обработка у вызывающего | Требует try-catch на каждый submit |

CallerRuns выбран дефолтным, потому что при перегрузке продюсер автоматически замедляется, давая пулу время разобрать накопившиеся задачи. Это безопаснее молчаливой потери задач и не требует дополнительных структур данных. Основной недостаток — если продюсер критичен по времени, его задержка может быть неприемлема.

---

## Анализ производительности

### Сравнение с ThreadPoolExecutor (JDK)

| Параметр | JDK TPE | CustomThreadPool |
|---|---|---|
| Архитектура очереди | Одна общая BlockingQueue | N очередей (по одной на поток) |
| Конкуренция за очередь | Высокая при большом N потоков | Снижена за счёт partitioning |
| Балансировка | FIFO / work-stealing (FJP) | Round-Robin + Least-Loaded |
| Накладные расходы | Минимальные (JDK-оптимизации) | +10-20% из-за per-submit лока |
| Гибкость политик отказа | RejectedExecutionHandler | Та же концепция, легко расширить |

На однотипных CPU-bound задачах JDK `ThreadPoolExecutor` будет быстрее за счёт зрелых JIT-оптимизаций. Преимущество per-worker очередей проявляется при высоком темпе поступления задач (от ~1000 task/s), когда конкуренция за общую очередь становится узким местом.

### Влияние параметров на производительность

**corePoolSize** — оптимум примерно равен числу доступных CPU
(`Runtime.getRuntime().availableProcessors()`). Для IO-bound задач можно брать CPU x 2-4,
потому что потоки большую часть времени ждут, а не считают.

**queueSize** — маленькая очередь (5-10) быстро триггерит масштабирование до maxPoolSize,
задачи не накапливаются. Большая очередь (100+) сглаживает пики, но увеличивает latency
отдельных задач, потому что они могут долго ждать в хвосте.

**keepAliveTime** — короткое значение (1-2 с) приводит к частому пересозданию потоков
при пульсирующей нагрузке. Длинное (30-60 с) амортизирует стоимость создания потока,
но держит лишние потоки в памяти в периоды простоя.

**minSpareThreads** — значение 1-2 даёт разумный буфер без лишних потоков. Слишком
большое значение вхолостую занимает память (около 1 MB стека на поток в JVM).

### Рекомендуемые настройки для высокой нагрузки

```java
CustomThreadPool pool = CustomThreadPool.builder()
    .corePoolSize(Runtime.getRuntime().availableProcessors())
    .maxPoolSize(Runtime.getRuntime().availableProcessors() * 2)
    .queueSize(50)
    .minSpareThreads(2)
    .keepAliveTime(30, TimeUnit.SECONDS)
    .rejectedHandler(RejectedTaskHandler.callerRuns())
    .build();
```

---

## Логирование

Все события фиксируются через `PoolLogger` с меткой компонента и временем в формате `HH:mm:ss.SSS`:

```
[12:00:00.001] [ThreadFactory ] Creating new thread: MyPool-worker-1
[12:00:00.002] [Pool          ] Task accepted into queue #0: Task-1
[12:00:00.003] [Worker        ] MyPool-worker-1 executes Task-1
[12:00:03.005] [Worker        ] MyPool-worker-2 idle timeout, stopping.
[12:00:03.005] [Worker        ] MyPool-worker-2 terminated.
[12:00:05.010] [Rejected      ] Task Task-9 was rejected due to overload!
```

---

## Сравнение с Tomcat / Jetty

| | Tomcat (NIO Connector) | Jetty (QTP) | CustomThreadPool |
|---|---|---|---|
| Базовый исполнитель | ThreadPoolExecutor | QueuedThreadPool | per-worker queues |
| Очереди | 1 shared | 1 shared (с priority) | N per-worker |
| minSpareThreads | есть (встроено) | есть | есть |
| Динамическое масштабирование | есть | есть | есть |
| Rejection policy | Abort + queue wait | custom | CallerRuns/Discard/Abort |
| Мониторинг / JMX | есть | есть | через PoolLogger |
| Production-ready | да | да | учебная реализация |

Tomcat и Jetty используют единую очередь, потому что их NIO-слой уже разделяет I/O и
обработку запросов — конкуренция за очередь там не является узким местом. В данном пуле
per-worker очереди актуальны для сценариев, где задачи желательно привязать к конкретному
потоку (locality), или когда нагрузка неравномерно распределена между продюсерами.
