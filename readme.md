# Readme

1. run docker-compose.yml mysql container, db `olympic_dataset` will be created automatically
2. import olympic_dataset_athlete_event_results.sql to the database `olympic_dataset`


3. Run all services in docker-compose to create local apache-airflow

```
docker-compose down
docker-compose up --build
```

After airflow instance is up - create connection

- name: mysql_default
- host: mysql-lab07
- login: root
- port: 3306
- schema: olympic_dataset

Configure connection in airflow.cfg

```
[database]
sql_alchemy_pool_size = 20
sql_alchemy_max_overflow = 30
sql_alchemy_pool_timeout = 60
```

# Task

Add DAG: ./dags/lab.py

![schema.png](img/schema.png)

# Sample of work with success all

![dag.png](img/dag.png)

![dag_logs.png](img/db_logs.png)

# Sample of work with 35 sec delay


![dag_logs.png](img/dag_logs.png)
