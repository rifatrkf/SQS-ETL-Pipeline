# SQS ETL Pipeline

## 1. Why Python?
I decided to use Python 3 for this assignment because it has a great ecosystem for data engineering tasks. I used `boto3` to interact with LocalStack SQS and `psycopg2` for the PostgreSQL database operations. It keeps the code clean, readable, and easy to maintain.

## 2. Requirements
Before running the project, make sure you have the following installed on your machine:
- Docker and docker-compose
- Go (to generate the SQS messages)
- `make` utility

## 3. Setup
To keep credentials secure and avoid hardcoding, I use environment variables. 
Please create your `.env` file by copying the provided example:

```bash
cp .env.example .env
```

*(Note: The default values in `.env.example` are already set up to work out of the box with the LocalStack and Postgres environment).*

## 4. How to Run & Use the Tool
I have prepared a `Makefile` to make the testing and usage process automated. 

**Usage (Options & Parameters):**
This ETL tool is intentionally designed to be parameter-less at runtime. Instead of passing manual command-line arguments (options/parameters), all necessary configurations (such as Queue URLs, Regions, and DB credentials) are injected seamlessly via the `.env` file. This adheres to the 12-Factor App methodology for better security and containerization.

**To run everything end-to-end:**
```bash
make all
```
*This single command will start the Docker containers, wait for LocalStack to be fully ready, run the Go message generator, build the Python consumer image, and process the SQS queue.*

**Manual execution:**
If you prefer to run it step-by-step:
1. `make up` (starts the infrastructure)
2. `make generate` (sends messages to the queue)
3. `make run-docker` (runs the Python ETL tool)

## 5. Checking the Results
After the pipeline finishes processing, you can easily check the database records by running:

```bash
make check-db
```

*This will query the PostgreSQL container and print the inserted data directly to your terminal.*

## 6. Technical Decisions & Challenges
- **Schema Differences:** The events have different structures (`route` vs `locations`) and date formats. I handled this dynamically in the `transform()` function, standardizing all dates to `YYYY-MM-DD HH:MM:SS` and calculating the missing `end_date` using Python's `timedelta`.
- **Idempotency:** To prevent duplicate data if the tool processes the same message twice, I used Postgres' `ON CONFLICT (id) DO UPDATE` (upsert) feature.
- **Poison Pill Handling:** If the SQS sends a malformed JSON message, the script will catch the error, log a warning, and immediately delete the bad message from the queue to prevent infinite retry loops.
- **Zero Data Loss:** The `delete_message` function is only triggered *after* the data is successfully committed to the database.

## 7. Development Approach & Tooling
In the spirit of transparency and modern engineering practices, I want to note that I leverage AI tools (like LLMs) as sparring partners during my development workflow. I use them to brainstorm edge cases, speed up boilerplate writing, and refine my documentation phrasing.

However, all the core architectural decisions in this project such as choosing the Upsert logic for idempotency, implementing Guard Clauses, handling the SQS "poison pills," and structuring the containerized environment are purely my own. I fully understand the logic, flow, and potential bottlenecks of every line of code in this pipeline. 

I believe a modern engineer should use the best tools available to deliver efficient and clean results, while always maintaining 100% ownership, accountability, and deep understanding of the final system.