# consumer.py
import os, sys, json
from kafka import KafkaConsumer, TopicPartition
from subprocess import check_output
import report_pb2
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

os.environ["CLASSPATH"] = str(check_output([os.environ["HADOOP_HOME"]+"/bin/hdfs", "classpath", "--glob"]), "utf-8")

broker     = 'localhost:9092'
topic_name = 'temperatures'

def main():
    if len(sys.argv) != 2:
        print("Usage: python consumer.py <partition_number>")
        sys.exit(1)
    partition_id = int(sys.argv[1])

    # TODO: Create KafkaConsumer using manual partition assignment
    consumer = KafkaConsumer(bootstrap_servers=[broker])
    topic_partition = TopicPartition(topic_name, partition_id)
    consumer.assign([topic_partition]) 

    json_filename = f"partition-{partition_id}.json"
    if os.path.exists(json_filename):
        with open(json_filename, 'r') as f:
            checkpoint = json.load(f)
            last_offset = checkpoint["offset"]
            batch_num = checkpoint["batch_id"] + 1
            consumer.seek(topic_partition, last_offset)
    else:
        consumer.seek_to_beginning()
        batch_num = 0

    hdfs = pa.fs.HadoopFileSystem(host="boss", port=9000)
    while(True): 
        rows = []
        batch = consumer.poll(1000)
        for topic_partition, messages in batch.items():
            for msg in messages:
                report = report_pb2.Report()
                report.ParseFromString(msg.value)

                row = {
                    "station_id": report.station_id,
                    "date": report.date,
                    "degrees": report.degrees
                }

                rows.append(row)
        
        df = pd.DataFrame(rows)
        table = pa.Table.from_pandas(df)
        
        hdfs_path = f"/data/partition-{partition_id}-batch-{batch_num}.parquet"
        hdfs_path_tmp = hdfs_path + ".tmp"

        with hdfs.open_output_stream(hdfs_path_tmp) as f:
            pq.write_table(table, f)

        hdfs.move(hdfs_path_tmp, hdfs_path)

        current_offset = consumer.position(topic_partition)
        checkpoint_data = {
            "batch_id": batch_num,
            "offset": current_offset
        }
        with open(json_filename, 'w') as f:
            json.dump(checkpoint_data, f)

        batch_num += 1
if __name__ == '__main__':
    main()

