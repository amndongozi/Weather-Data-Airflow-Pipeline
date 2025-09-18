***Overview***
==============

This project is a complete and automated ETL (Extract, Transform, Load) pipeline for ingesting live weather data.
It is built to showcase foundational data engineering skills using Apache Airflow, Python, and a PostgreSQL database.
The pipeline runs daily to ensure data is always fresh and ready for analysis.

***Project Contents***
======================

This Astro project contains the following files and folders:

- **DAGs**: This folder contains the Python files for the Airflow DAGs.

- **Weather Pipeline**: This DAG demonstrates a three-stage ETL pipeline: 

  - Extract: Connects to a public API to pull live weather data.

  - Transform: Cleans and structures the raw data into a usable format.

  - Load: Inserts the final data into a PostgreSQL database table.
  
- **Tool Stack**:

  - Apache Airflow: Used for pipeline orchestration and scheduling.

  - Astronomer: The platform for deploying and managing the Airflow environment.

  - Docker: Used to containerize the development environment.

  - Python: The core language for all ETL tasks.

  - PostgreSQL: The destination database for the clean, structured data.

- **Requirements.txt**: This file specifies the Python packages needed for your DAG, including requests for the API calls and psycopg2 for the database connection.

***Deploy Project Locally***
============================

1. After downloading the Astronomer CLI, you initialise the astronomer project with ```'astro dev init'```.

2. Start Airflow on your local machine by running ```'astro dev start'```.

This command will spin up 4 Docker containers on your machine, each for a different Airflow component:

- Postgres: Airflow's Metadata Database
- Webserver: The Airflow component responsible for rendering the Airflow UI
- Scheduler: The Airflow component responsible for monitoring and triggering tasks
- Triggerer: The Airflow component responsible for triggering deferred tasks

3. Verify that all 4 Docker containers were created by running ```'docker ps'```.

Running 'astro dev start' will start the project with the Airflow Webserver exposed at port 8080 and Postgres exposed at port 5434.
If you already have either of those ports allocated, you can either [stop your existing Docker containers or change the port](https://www.astronomer.io/docs/astro/cli/troubleshoot-locally#ports-are-not-available-for-my-local-airflow-webserver).

4. Access the Airflow UI for the Airflow project. To do so, go to http://localhost:8080/ and log in with 'admin' for both your Username and Password.
You should also be able to access your Postgres Database at 'localhost:5434/postgres'.
