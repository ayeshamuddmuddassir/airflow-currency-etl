FROM astrocrpublic.azurecr.io/runtime:3.4-1
LABEL docker.networking="Airflow joins custom bridge network etl_network to reach MongoDB at host mongo"
LABEL docker.persistent_storage="MongoDB data persisted in named volume mongo_data at /data/db"
