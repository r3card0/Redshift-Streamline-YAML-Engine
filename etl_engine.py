import os
import yaml
import logging
import pandas as pd
from datetime import datetime
from sqlalchemy.engine import URL
from sqlalchemy import create_engine
from configparser import ConfigParser

def setup_logging():
    """
    Configures and initializes the logging system of the ETL pipeline.

    This function creates a dedicated log directory (If it does not exists), 
    generates a log file named with the current execution date, and configures
    the Python logging module to write messages both to the log file and the console.
    The minimum logging level is set to INFO.

    The logger is intended to track ETL execution events such as extraction,
    transformation, loading steps, warnings and errors.

    Args:
        None
    
    Returns:
        logging.Logger: A configured instance associated with the current
        module.

    Raises:
        OSError: If the log directory cannot be created
    """
    log_dir = "logs"
    os.makedirs(log_dir, exist_ok=True)

    # Name of the file based on the current date
    log_filename = f"etl_run_{datetime.now().strftime('%Y-%m-%d')}.log"
    log_path = os.path.join(log_dir,log_filename)

    # Configuration
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(message)s",
        handlers=[
            logging.FileHandler(log_path),  # Save in file
            logging.StreamHandler()         # Show in terminal
        ]
    )

    return logging.getLogger(__name__)

# Activate Logger
logger = setup_logging()

def load_pipeline_config(yaml_file:str) -> dict:
    """
    Loads ETL pipeline configuration parameters from a YAML file.

    This function validates the existence of the specified YAML file,
    reads its content, and converts them into a Python dictionary.
    The configuration typically includes connection settings, 
    file paths, and other parameters required during ETL execution.

    The function is intended to be executed during the initialization
    phase of the ETL pipeline.  

    Args:
        yaml_file (str): Path to the YAML configuration file.

    Returns:
        dict: Dictionary containing the parsed configuration parameters.

    Raises:
        FileNotFoundError: If the specific YAML file does not exist.
        yaml.YAMLError: If the YAML file contains syntaxis errors.
    """
    
    

    # Validate the existance of the YAML file
    if not os.path.exists(yaml_file):
        logger.error(f"❌ File not found in: {yaml_file}")
        raise FileNotFoundError(f"File not found: {yaml_file}")
    
    # Read YAML file
    try:
        with open(yaml_file,"r",encoding="utf-8") as file:
            config = yaml.safe_load(file)
            logger.info(f"✅ Connection data successfully loaded from: {yaml_file}")
            return config
    except yaml.YAMLError as e:
        logger.error(f"❌ Syntaxis Error in file: {e}")
        raise

def get_db_credentials(config_dict:dict):
    """
    Retrieves database connection credentials from an INI file.

    This function reads connection parameters from a configuration dictionary. 
    Validates that the referenced INI file exists, and extracts the credentials
    from the specified section. The result is returned as a Python dictionary
    that can be used to establish database connection during the 
    ETL initialization phase.  

    Args:
        config_dict (dict): Dictionary containing pipeline configuration
        parameter, including the INI file path and section name.

    Returns:
        dict: Dictionary containing database connection settings such as 
        host, user, password, port, and database name.
    
    Raise:
        FileNotFoundError: If the specific INI does not exist.
        KeyError: If required configuration keys are missing.
        Exception: If the specified section parameter does not exist in the INI file.
    """

    # Get Data
    connection = config_dict.get("connection")

    if not connection:
        raise KeyError("❌ Missing 'connection' configuration")
    
    BASE_DIR = os.path.dirname(os.path.abspath(__file__))
    ini_relative_path = connection.get("connection_file")
    ini_path = os.path.join(BASE_DIR,ini_relative_path)

    section = connection.get("section")

    # Initiate Parser
    parser = ConfigParser()

    if not os.path.exists(ini_path):
        logger.warning(f"❌ File not found in: {ini_path}.")
        raise FileNotFoundError(f"❌ File not found in: {ini_path}.")
    
    parser.read(ini_path)

    # Evaluates if the section parameter exists 
    # and convertir it in a dictionary
    if parser.has_section(section):
        db_credentials = dict(parser.items(section))
        logger.info(f"✅ Access credentials successfully obtained of {section} section")
        return db_credentials
    
    else:
        logger.warning(f"⚠️ Section [{section}] not found in the {ini_path} file")
        raise Exception(f"Section [{section}] not found in the {ini_path} file")

def create_redshift_engine(db_credentials:dict):
    """
    Creates abd configures a SQLAlchemy Engine for Amazon Redshift connections.

    This function builds a connection URL using database credentials provided
    in a dictionary and initializes a SQLAlchemy Engine configured with 
    connection validation ('pool_pre_ping=True') and SSL encryption ('sslmode': 'require')from a 
    The engine is intended to be used during the initialization phase of the ETL
    pipeline to enable secure connections for data extraction and loading.

    Args:
        db_credentials (dict): Dictionary containing database connection settings 
        such as host, user, password, port, and database name.

    Returns:
        Engine: Configured SQLAlchemy Engine instance for Redshift connections.

    Raise:
        Exception: If the engine creation process fails due to invalid
        credentials, network issues, or driver configuration errors.
    """

    try:
        # 1. protect password against special characters
        #safe_password = quote_plus(dict1.get("password"))

        # 2. URL in a structured way
        connection_url = URL.create(
            drivername="redshift+psycopg2",
            username=db_credentials.get("user"),
            password=db_credentials.get("password"),
            host=db_credentials.get("host"),
            port=db_credentials.get("port"),
            database=db_credentials.get("database")

        )

        # 3. Create the engine
        redshift_engine = create_engine(
            connection_url, 
            pool_pre_ping=True,
            connect_args={
                'sslmode': 'require'
            }
        )
        logger.info("✅ SQLAlchemy Engine successfully created.")
        return redshift_engine
    
    except Exception as e:
        logger.error(f"❌ Error to create the Engine: {e}")
        raise

def extract_data_in_chunks(engine:object, config_dict:dict,task_parameters_dict:dict):
    """
    Extracts data from Amazon Redshift in chunked batches and writes results
    to Parquet files.

    This function executes a SQL query defined in an external script using a
    configured SQLAlchemy engine. The query results are read in chunks to 
    handle large datasets efficiently and avoid memory overload.

    Each chunk is exported as a compressed Parquet file to a target directory
    specified in the task configuration. Chuck size, compression method, and 
    other control-flow parameters are defined in the ETL configuration file.

    The function is tipically used during the Extract phase of the ETL pipeline.

    Args:
        engine (Engine): Configured SQLAlchemy Engine instance for Redshift connections.
        config_dict (dict): Dictionary containing pipeline configuration
        parameters, chunk size and compression settings.
        task (dict): Dictionary containing the task parameters such as id, sql_file path
        target_dir, partition_column and activation flag.

    Returns:
        None: Extracted data is written to Parquet files in the target directory.

    Raises:
        FileNotFoundError: If the SQL path does not exist.
        Exception: If query execution or file writing fails.    
    """
    # Getting root path
    BASE_DIR = os.path.dirname(os.path.abspath(__file__))

    # 1. Data Preparation
    flow_size = config_dict["control_flow"]["chunk_size"]
    compression_method = config_dict["control_flow"]["compression"]

    # 1.1 Getting Task's parameters
    task_id = task_parameters_dict.get("id")

    sql_realtive_path = task_parameters_dict.get("sql_file")
    sql_path = os.path.join(BASE_DIR,sql_realtive_path)

    target_relative_path = task_parameters_dict.get("target_dir")
    target_path = os.path.join(BASE_DIR,target_relative_path)

    # 1.2 Read SQL 
    if not os.path.exists(sql_path):
        logger.error(f"❌ File not found in: {sql_path}")
        raise FileNotFoundError(f"File not found in: {sql_path}")
    
    with open(sql_path,"r",encoding="utf-8") as file:
        sql_query = file.read()

    # 1.3 Validation of the destination directory
    os.makedirs(target_path, exist_ok=True)

    # 2. Ejecution
    logger.info(f"Initiating extraction process for: {task_id}")
    logger.info(f"Blocks of: {flow_size} records | Compression: {compression_method}")

    try:
        with engine.connect() as connection:
            raw_conn = connection.connection

            reader = pd.read_sql(
                sql=sql_query, 
                con=raw_conn, 
                chunksize=flow_size
                )

            for i, chunk_df in enumerate(reader):
                file_name = f"{task_id}_part_{i}.parquet"
                full_file_path = os.path.join(target_path, file_name)

                chunk_df.to_parquet(
                    full_file_path,
                    engine="pyarrow",
                    compression=compression_method,
                    index=False
                )

                logger.info(f"✅ Block {i}, successfully saved in {file_name}")
    except Exception as e:
        logger.error(f"❌ Extraction's Error: {task_id}: {e}")
        raise
    
    logger.info(f"Extraction process completed. Files in: {target_path}")