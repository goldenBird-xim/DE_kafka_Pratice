from kafka_consumer import Consumer
from constants import BIKES_STATION_STATUS_TOPIC, BIKES_STATIONS_INFORMATION_TOPIC


from kafka_consumer import Consumer
from constants import (
    BIKES_STATION_STATUS_TOPIC,
    BIKES_STATIONS_INFORMATION_TOPIC,
)


class Consume:
    def __init__(self):
        self.consumer_group = Consumer("citi_bike_stations")

    def consume(self):
        self.consumer_group.subscribe_consumer([
            BIKES_STATION_STATUS_TOPIC,
            BIKES_STATIONS_INFORMATION_TOPIC,
        ])

        try:
            for message in self.consumer_group.consumer:
                print(
                    message.topic,
                    message.partition,
                    message.offset,
                    message.value,
                )

                # Message process hone ke baad position save karo
                self.consumer_group.consumer.commit()
        finally:
            self.consumer_group.consumer.close()


if __name__ == "__main__":
    consumer_instance = Consume()
    consumer_instance.consume()