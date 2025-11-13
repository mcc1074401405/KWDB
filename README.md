KWDB SQL Migrator

MySQL dump (.sql) → KWDB relational engine converter and importer. 

## 核心功能

**智能语法转换**：基于 SQLGlot 实现 MySQL 到 KWDB 语法的自动转换，支持数据类型映射、AUTO_INCREMENT 转 SEQUENCE、索引和约束的提取与重构。

**Kafka 流式并行导入**：采用 Kafka 作为消息中间件，实现大规模数据的流式并行 INSERT。支持按表分组、智能分区分配、批量发送和消费，显著提升大数据量迁移效率。系统会根据数据量自动调整 Kafka topic 分区数和数据库连接池大小，优化资源利用。

**事务安全保障**：支持完整的事务模式，确保 DDL、INSERT 和约束执行的原子性。迁移失败时自动回滚，保证数据一致性。

**迁移后校验**：提供行数统计、结构对比等校验功能，生成详细的迁移报告，确保数据迁移的准确性。

**错误修改提示**：根据错误源明确指出错误的语句、列或系统错误。

## 技术架构

- **解析层**：使用 SQLGlot 解析 MySQL SQL 语句，提取表结构、数据、约束等信息
- **转换层**：将 MySQL 语法转换为 KWDB 兼容的 PostgreSQL 语法
- **执行层**：支持两种模式
  - Kafka 流式模式：适用于大数据量迁移，通过 Kafka 实现并行处理
  - 直接执行模式：适用于小数据量或特殊场景，直接执行 SQL 语句
- **校验层**：对比源库和目标库的数据和结构，生成验证报告

目录
- 环境要求
- 安装
- Kafka安装与配置
- 快速开始
- 运行参数（CLI）
- 测试（单元/集成）
- 常见问题（FAQ）
- 使用效果 


环境要求
- Python 3.9+
- JDK 11+
- KWDB开源版
- Kafka 3.x（推荐 kafka_2.13-3.9.0）

Kafka安装与配置：

1. **下载 Kafka 并安装到 /opt/kafka，设置 KAFKA_HOME**
```bash
# 下载 Kafka 2.13-3.9.0
wget https://downloads.apache.org/kafka/3.9.0/kafka_2.13-3.9.0.tgz
tar -xzf kafka_2.13-3.9.0.tgz

# 安装到 /opt/kafka
sudo mv kafka_2.13-3.9.0 /opt/kafka

# 环境变量
echo 'export KAFKA_HOME=/opt/kafka' >> ~/.bashrc
echo 'export PATH="$KAFKA_HOME/bin:$PATH"' >> ~/.bashrc

**验证环境变量是否生效：**
```bash
echo $KAFKA_HOME  # 应该输出 /opt/kafka
which kafka-topics.sh  # 应该显示 /opt/kafka/bin/kafka-topics.sh
```

2. **启动 Zookeeper**
后台运行：
```bash
$KAFKA_HOME/bin/zookeeper-server-start.sh -daemon $KAFKA_HOME/config/zookeeper.properties
```

3. **启动 Kafka Broker**
后台运行：
```bash
$KAFKA_HOME/bin/kafka-server-start.sh -daemon $KAFKA_HOME/config/server.properties
```

4. **验证 Kafka 是否启动成功**
```bash
# 列出所有 topic（应该返回空或已有 topic）
$KAFKA_HOME/bin/kafka-topics.sh --bootstrap-server 127.0.0.1:9092 --list
```

5. **停止 Kafka（需要时）**
```bash
# 停止 Kafka Broker
$KAFKA_HOME/bin/kafka-server-stop.sh
# 停止 Zookeeper
$KAFKA_HOME/bin/zookeeper-server-stop.sh
```

快速开始

KWDB数据库使用： cd /home/go/src/gitee.com/kwbasedb/install/bin 
非安全模式打开数据库：./kwbase start-single-node --insecure --listen-addr=:26257 --background
数据库shell: ./kwbase sql --insecure --host=localhost:26257 
关闭数据库： pgrep -f "kwbase start-single-node" 
非安全模式连接数据库： postgresql://root@127.0.0.1:26257/defaultdb?sslmode=disable 


安装项目
python -m venv .venv && source .venv/bin/activate
pip install -e .

运行前确保开启Zookeeper、kafka broker和KWDB数据库

开启Zookeeper、kafka broker：
$KAFKA_HOME/bin/zookeeper-server-start.sh -daemon $KAFKA_HOME/config/zookeeper.properties
$KAFKA_HOME/bin/kafka-server-start.sh -daemon $KAFKA_HOME/config/server.properties

进入数据库目录： 如 cd /home/go/src/gitee.com/kwbasedb/install/bin 
打开数据库： ./kwbase start-single-node --insecure --listen-addr=:26257 --background

两种kafka迁移方式：

1. 直接从mysql文件进行语法转换并迁移到KWDB数据库

从mysql文件开始Kafka 流式迁移

```bash
kwdb-migrate kafka-migrate \
  --mysql-file /path/to/mysql_dump.sql \
  --db-connection-string "postgresql://user:pass@host:26257/db?sslmode=disable" \
  --validate
```
例如： kwdb-migrate kafka-migrate   --mysql-file /SqlMigration/sql/tpch.sql  --db-connection-string "postgresql://root@127.0.0.1:26257/tpch?sslmode=disable" --validate

**Kafka 迁移事务模式**：
- 默认情况下，**DDL + Constraints** 在事务中执行
- **INSERT** 阶段：每个 Consumer 使用独立事务（保持并行性能）
- **失败回滚**：如果 INSERT 或 Constraints 失败，DDL 会被回滚（完全回滚）
- 使用 `--no-transaction` 可禁用事务模式（分阶段执行，不保证原子性）

注：如果重复执行迁移命令，且上一次成功执行，需要先删除KWDB对应数据库

2. 先通过mysql文件转换为三种KWDB文件，再根据这三个文件进行迁移

1) 仅转换（MySQL → KWDB SQL）
```bash
kwdb-migrate convert \
  -f /path/to/mysql_dump.sql \
  --out /tmp/kwdb_converted.sql
```
生成：
- /tmp/kwdb_converted_schema.sql（DDL）
- /tmp/kwdb_converted_data.sql（DML）
- /tmp/kwdb_converted_constraints.sql（索引/约束）

例如：kwdb-migrate convert -f /SqlMigration/sql/tpch.sql --out /SqlMigration/sql/kwdb_tpch.sql


2) 从生成的kwdb sql文件开始Kafka 流式迁移
  kwdb-migrate kafka-migrate \
    --ddl-file /path/to/kwdb_converted_schema.sql \
    --insert-file /path/to/kwdb_converted_data.sql \
    --constraints-file /path/to/kwdb_converted_constraints.sql \
    --db-connection-string "postgresql://user:pass@host:26257/db?sslmode=disable" \
    --validate
```

例如：kwdb-migrate kafka-migrate --ddl-file /tmp/sql/tpch_schema.sql  --insert-file /tmp/sql/tpch_data.sql  --constraints-file /tmp/sql/tpch_constraints.sql --db-connection-string "postgresql://root@127.0.0.1:26257/tpch?sslmode=disable"  --validate

此外，本项目额外实现了一种直接执行SQL命令不使用kafka的模式，用来实现特例情况小数据量下的数据库迁移

直接迁移，不使用kafka（转换+执行）
```bash
kwdb-migrate migrate \
  --mysql-file /path/to/mysql_dump.sql \
  --db-connection-string "postgresql://user:pass@host:26257/db?sslmode=disable"
```
直接迁移也可以先使用三个生成的KWDB文件进行迁移。

运行参数（CLI）
通用 DB 连接：
- `--db-connection-string`: postgresql://user:password@host:port/database?sslmode=disable

convert：
- `-f/--file` MySQL 源文件
- `--out` 输出路径前缀（自动生成 schema/data/constraints 文件）

migrate：直接迁移模式
- 输入：`--mysql-file` 或 `--ddl-file + --insert-file + --constraints-file`
- `--validate` 迁移后校验（行数+结构对比，并生成报告文件）

kafka-migrate：kafka迁移模式
- 输入：`--mysql-file` 或 `--ddl-file + --insert-file + --constraints-file`
- Kafka：
  - `--kafka-servers` （可选，默认 localhost:9092）
  - `--kafka-topic-prefix` （可选，默认 sql_migration_insert）
- 事务模式（默认启用）：
  - `--no-transaction` 禁用事务模式（默认：启用事务，DDL + Constraints 在事务中，INSERT 独立事务，失败时完全回滚）

测试
- 单元测试：
  ```bash
  pip install pytest
  pytest -q tests/unit -s
  
  逐个测试：pytest -s tests/unit/test_transformer.py
  
  ```
  -集成测试：需要提前在KWDB数据库中创建test数据库，并在命令中指定数据库名称
  ```bash
  . .venv/bin/activate
  KWDB_DSN=postgresql://root@127.0.0.1:26257/demo?sslmode=disable \
  KAFKA_BOOTSTRAP=127.0.0.1:9092 \
  pytest -q tests/integration/test.py -s
  ```
  例如：KWDB_DSN=postgresql://root@127.0.0.1:26257/test?sslmode=disable KAFKA_BOOTSTRAP=127.0.0.1:9092 pytest -q tests/integration/test.py -s


常见问题（FAQ）
- NoBrokersAvailable / DNS 失败：使用 127.0.0.1:9092；检查 `advertised.listeners`；`kafka-topics.sh --bootstrap-server 127.0.0.1:9092 --list` 验证。
- “Deprecated Producer config: buffer_memory”：kafka-python 的弃用警告，不影响功能，可忽略或移除该配置使用默认。


使用效果

本项目在机器Intel(R) Core(TM) i7-14650HX 上使用wsl2 ubuntu.20.04.1，7.61GB RAM，使用tpch数据集进行测试，分别测试了352MB和1.16G的SQL文件。
352MB的tpch数据库有8张表，总共259万多条数据，从语法转换到全部迁移大概需要110s,insert语句插入速率为51908条/s；
1.16G的tpch数据库有8张表，总共有866万多条数据，从语法转换到全部迁移大概需要340s，insert语句插入速率为59732条/s。

数据集地址：https://github.com/gregrahn/tpch-kit

在MYSQL中安装tpch数据库后，先使用mysqldump -u root -p --skip-add-locks --databases tpch > /tmp/sql/tpch.sql 命令导出SQL文件，再使用本项目进行迁移。
例如：
352MB的tpch数据库测试报告如下：
============================================================
<img width="1569" height="1095" alt="0c24d05afc02105848200c69e5574330" src="https://github.com/user-attachments/assets/ab8f7106-e3ab-42ac-bf96-ea37f1a9b5d5" />


