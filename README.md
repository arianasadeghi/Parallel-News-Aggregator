#  Parallel News Aggregator (Java Multi-threading)

A high-performance data processing engine developed in **Java** that aggregates, filters, and analyzes large sets of news articles using multi-threaded execution. This project focuses on efficient parallelization and thread synchronization.

##  Key Features

* **Multi-stage Thread Synchronization:** Implements a 4-phase processing pipeline (Reading, Deduplication, Processing, and Writing) synchronized via CyclicBarrier to ensure data consistency across threads.
* **Thread-Safe Data Structures:** Utilizes ConcurrentHashMap and Collections.synchronizedList for concurrent access to global data, minimizing contention and avoiding race conditions.
* **Smart Deduplication:** Advanced logic for identifying unique articles based on UUID and normalized titles (handling special formatting like newlines).
* **Parallel File Processing:** Efficiently distributes the workload by assigning chunks of files and internal processing tasks to a configurable number of worker threads.
* **Language & Keyword Analysis:** Parallel extraction and counting of unique keywords (excluding stop words) for English-language articles.

##  Technologies & Tools
* **Language:** Java 17
* **Concurrency:** `Thread`, `CyclicBarrier`, `ConcurrentHashMap`
* **Build System:** Maven & Makefile
* **Library:** Jackson Databind (for JSON parsing)

##  How to Run Locally

### Build the Project
* make build
### Run the Aggregator
* make run ARGS="<num_threads> <articles_file> <inputs_file>"
#### Example:
* make run ARGS="4 articles.txt inputs.txt"