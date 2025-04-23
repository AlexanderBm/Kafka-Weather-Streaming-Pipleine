from kafka import KafkaAdminClient, KafkaProducer, KafkaConsumer
from kafka.admin import NewTopic
from kafka.errors import TopicAlreadyExistsError, UnknownTopicOrPartitionError
import time
import os
from sqlalchemy import create_engine, text
import report_pb2

if __name__ == "__main__":
    project = os.environ["PROJECT"]

    broker = f"{project}-kafka"
    admin = KafkaAdminClient(bootstrap_servers=[broker])
    
    try:
        admin.delete_topics(["temperatures"])
        time.sleep(3)
    except UnknownTopicOrPartitionError:
        pass
    
    admin.create_topics([
        NewTopic("temperatures", replication_factor=1, num_partitions=4)
    ])

    mysql_host = f"{project}-mysql-1"

    engine = create_engine(f"mysql+mysqlconnector://root:abc@{mysql_host}:3306/CS544")
    conn = engine.connect()

    producer = KafkaProducer(
        bootstrap_servers=[broker],
        retries=10,
        acks='all',
        key_serializer=lambda k: k.encode('utf-8'),
        value_serializer=lambda v: v.SerializeToString()
    )


    last_id = 0

    while True:
        result = conn.execute(text("SELECT * FROM temperatures WHERE id > :id ORDER BY id"), {"id": last_id})
        rows = result.fetchall()
        
        for row in rows:
            data = row._mapping
            last_id = data["id"]
            
            report = report_pb2.Report(
                date=str(data["date"]),
                degrees=float(data["degrees"]),
                station_id=str(data["station_id"])
            )

            producer.send("temperatures", key=data["station_id"], value=report)
            print(f"Sent report: {report}")

        conn.commit()





