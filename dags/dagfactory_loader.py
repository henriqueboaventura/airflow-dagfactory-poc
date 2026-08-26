from dagfactory import load_yaml_dags

# Recursively scans /Users/hboavent/Projects/personal/airflow/dags for *.yml/*.yaml config files,
# so each project subfolder's config.yml becomes its own DAG.
load_yaml_dags(
    globals_dict=globals(),
    dags_folder="/Users/hboavent/Projects/personal/airflow/dags",
)
