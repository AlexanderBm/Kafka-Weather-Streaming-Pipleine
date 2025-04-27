import os
from kafka import KafkaAdminClient, KafkaProducer, KafkaConsumer
import report_pb2

if __name__ == "__main__":   
    project = os.environ["PROJECT"]
    broker = f"{project}-kafka"

    consumer = KafkaConsumer(bootstrap_servers=[broker], group_id="debug")
    consumer.subscribe(["temperatures"])
    while(True):
        batch = consumer.poll(1000)
        for topic_partition, messages in batch.items():
            for msg in messages:
                report = report_pb2.Report()
                report.ParseFromString(msg.value)

                report_dict = {
                    "station_id": report.station_id,
                    "date": report.date,
                    "degrees": report.degrees,
                    "partition": topic_partition.partition
                }

                print(report_dict)

