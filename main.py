import os
from etl_engine import load_pipeline_config, get_db_credentials, create_redshift_engine, extract_data_in_chunks

if __name__ == "__main__":
    # 1. Load General Configuration
    BASE_DIR = os.path.dirname(os.path.abspath(__file__))

    config_path = os.path.join(BASE_DIR,"config","pipeline_config.yaml")

    full_config = load_pipeline_config(config_path)

    # 2. Start the Engine
    credentials = get_db_credentials(full_config)
    engine = create_redshift_engine(credentials)

    # 3. Execute the tasks
    for task in full_config["extractions"]:
        if task.get("active",True): # Executes only if it's active
            extract_data_in_chunks(engine,full_config,task)