# Redshift Streamline YAML- Engine

![Python](https://img.shields.io/badge/Python-3776AB?logo=python&logoColor=white)
![YAML](https://img.shields.io/badge/YAML-CB171E?logo=yaml&logoColor=white)
![AWS Redshift](https://img.shields.io/badge/AWS_Redshift-8C4FFF?logo=amazon-redshift&logoColor=white)
![Pandas](https://img.shields.io/badge/Pandas-150458?logo=pandas&logoColor=white)

# 🧭 Overview

This project implements a professional ETL (Extract, Transform, Load) process designed to extract data from an AWS Redshift relational database using external `.sql` query files. 

The solution is built to handle large volumes of data efficiently while maintaining high performance and reliability. It follows industry best practices for scalable ETL development, including clear separation of concerns, modular design and configuration-driven execution.

> emphasizes clean architecture, parameterization, and maintainability.

The pipeline is fully parameterized through a YAML configuration file, allowing flexible execution without modifying the source code. This approach enables easier maintenance, reusablity, and environment-specific customization (e.g., development, testing, production).

In addition, the process provides detailed monitoring and logging capabilities, giving full visibility into each stage of the pipeline, from extraction to transformation and load, ensuring transparency, traceability, and operational control

The project demonstrates:
* Structured and modular ETL design
* Configuration-driven development using YAML
* Secure and efficient data extraction from AWS Redshift
* Clean and maintainable implementation aligned with professional standards

This repository serves as both a practical ETL solution and reference implementation for building scalable and well-organized data pipelines.



# ⚙️ Installation

To clone this repository you can follow the traditional steps:

* Select a location into you directory and clone the repository:

    ```bash
    git clone https://github.com/r3card0/Redshift-Streamline-YAML-Engine.git
    ```
    
* Create a Python virtual environment
    
    ```bash
    python3 -m venv .venv_test
    ```
* Activate the virtual environment:
    ```bash
    source .venv_test/bin/activate
    ```

* Install the required libraries using the requirements.txt file
    
    ```bash
    pip install -r requirements.txt
    ```
    
    This step will install the following libraries.

    ```bash
    pandas==2.3.3
    psycopg2-binary==2.9.11
    pyarrow==23.0.0
    PyYAML==6.0.3
    SQLAlchemy==1.4.54
    sqlalchemy-redshift==0.8.14
    ```



# 🚗 Usage

This engine follows the **Configuration as Code (CaC)** philosophy. You don't need to modify the Python scripts; you only need to set up your credentials and define your tasks in the configuration files.

### 1. Setup Database Credentials
Create a file named `database.ini` inside the `config/` directory. Use the provided `database_template.ini` as a reference.

```ini
[redshift]
host=your-redshift-cluster-url.amazonaws.com
port=5439
database=your_db
user=your_user
password=your_password
```

**Note:** The `config/database.ini` file must be ignored by Git to keep your credentials secure. 

### 2. Configure the Pipeline

Edit `config/pipeline_config.yaml` to define which tables to extract. Use **relative paths** to ensure the project remains system-agnostic.

```yaml
# Connectivity
connection:
 connection_file: "database.ini"
 section: "analytics"
```

### 3. Run the Engine

Run the process:

```bash
python main.py
```

# 🤝 Contributing

Contributions are welcome! Please feel free to submit a Pull Request.

1. Fork the repository
2. Create your feature branch
3. Commit your changes
4. Push to the branch
5. Open a Pull Request

# 📃License
This project is licensed under the GNU General Public License

# 🚀 Project Motivation

In modern data ecosystems, the transition from raw data in a data warehouse (like AWS Redshift) to an accessible, performant format (like Apache Parquet) is a critical bottleneck.

This project was born from the need to create a production-ready ETL engine that solves common industry challenges:

* Memory Efficiency: Utilizing chunk-based extraction to handle millions of rows without crashing local system resources.
* System Agnosticism: Implementing dynamic path resolution (os.path) to ensure the code runs seamlessly on Windows, Linux, and macOS.
* Scalability: Decoupling logic from metadata via YAML, allowing developers to add new extraction tasks in seconds without touching the core logic.

# 🔗 References

* [The Twelve-Factor App (III. Config)](https://12factor.net/config)
* [AWS Big Data Blog (Partitioning)](https://aws.amazon.com/blogs/big-data/top-10-performance-tuning-tips-for-amazon-athena/)
* [Pandas Documentation (IO Tools](https://pandas.pydata.org/docs/user_guide/io.html)
* [SQLAlchemy - Documentation](https://docs.sqlalchemy.org/en/20/core/engines.html)


**Python**
* [logging - Basic Tutorial](https://docs.python.org/3/howto/logging.html#logging-basic-tutorial)
* [Configuration file parser](https://docs.python.org/3/library/configparser.html)
* [pep-249 Python Database API](https://peps.python.org/pep-0249/)

**Pandas**
* [Scaling to large datasets - Pandas](https://pandas.pydata.org/docs/user_guide/scale.html)

# 👤 Author
* GitHub: [r3card0](https://github.com/r3card0)
* LinkedIn: [Ricardo](https://www.linkedin.com/in/ricardordzsaldivar/)