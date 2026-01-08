import json
import os
import random
import time

import psycopg2
from kafka import KafkaProducer, errors
from redis import Redis

from utils import helper

PERSON_COUNT = 10_000  # 20_000  # 100_000
SHIFT_COUNT = 2_000
DUPLICATE_FACTOR = 2


def person_numbers(count: int):
    for i in range(SHIFT_COUNT, count):
        yield str(i + 1_000_000), f'Person №{i}'


def generate_calls(count: int):
    for j in range(DUPLICATE_FACTOR):
        for i in range(count):
            yield {
                'number': i + 1_000_000,
                'call_time': random.randint(0, 300),
                'event_id': 'a8f3c2d1-9b7e-4a1c-8f21-6d3e5b9c0f12',
                'timestamp': '2026-03-15T14:23:45Z',
                'event_type': 'call',
                'subscriber_id': '79031234567',
                'imei': '356789104567890',
                'cell_id': 'NL_AMS_10234',
                'location': {'lat': 52.3676, 'lon': 4.9041},
                'call_details': {
                    'direction': 'outgoing',
                    'destination_number': '4915123456789',
                    'duration_sec': 125,
                    'call_result': 'answered',
                },
                'network': {'operator': 'ExampleTel', 'technology': '4G', 'signal_strength_dbm': -85},
                'billing': {'cost_eur': 0.42, 'roaming': True},
            }


def generate_balances(count: int):
    for i in range(count):
        yield {'number': i + 1_000_000, 'balance': random.randint(-1_000, 1_000)}


if __name__ == '__main__':
    LOGGER = helper.get_logger()

    LOGGER.info('Waiting Redis-container...')
    with Redis(os.environ['REDIS_HOST'], int(os.environ['REDIS_PORT'])) as redis_conn:
        for key, value in person_numbers(PERSON_COUNT):
            redis_conn.set(key, value)
    LOGGER.info('Data was generated and sent to Redis')

    LOGGER.info('Waiting Kafka-container...')
    for _ in range(100):
        try:
            producer = KafkaProducer(
                bootstrap_servers=os.environ['KAFKA_ADDRESS'],
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            )
            for value in generate_calls(PERSON_COUNT):
                producer.send('calls', value)
            producer.flush()
            producer.close()
            LOGGER.info('Data was generated and sent to Kafka')
            break
        except errors.NoBrokersAvailable:
            time.sleep(0.2)
    else:
        LOGGER.error('Could not connect to Kafka')

    LOGGER.info('Waiting Greenplum-container...')
    for _ in range(200):
        try:
            with psycopg2.connect(
                host=os.environ['GP_HOST'],
                port=os.environ['GP_PORT'],
                dbname=os.environ['GP_DB'],
                user=os.environ['GP_USER'],
                password=os.environ['GP_PASSWORD'],
            ) as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        'create table if not exists balances (id serial primary key, number int, balance int, '
                        'updated_at timestamp default now())'
                    )
                    for value in generate_balances(PERSON_COUNT):
                        cur.execute(
                            'insert into balances (number, balance) values (%s, %s)',
                            (value['number'], value['balance']),
                        )
            LOGGER.info('Data was generated and sent to Greenplum')
            break
        except psycopg2.OperationalError:
            time.sleep(0.5)
    else:
        LOGGER.error('Could not connect to Greenplum')
