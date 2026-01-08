import json

from marshmallow import Schema, fields, post_load

from utils.entities import GreenplumSource, KafkaSource, SchemaFieldType, SourceType


class KafkaSourceSchema(Schema):
    address = fields.Str(description='Адрес', required=True, example='kafka:9092')
    topic = fields.Str(description='Название топика', required=True, example='calls')
    schema = fields.Dict(
        keys=fields.Str(),
        values=fields.Str(),
        description='JSON-схема [Поле - тип]',
        required=True,
        example=json.dumps(
            {
                'number': SchemaFieldType.INT.value,
                'call_time': SchemaFieldType.INT.value,
            },
            indent=4,
        ),
    )

    @post_load
    def make_object(self, data, **kwargs):
        return KafkaSource(source_type=SourceType.KAFKA, **data)


class PostKafkaSourceSchema(KafkaSourceSchema):
    name = fields.Str(description='Уникальное название', required=True, example='calls')

    @post_load
    def make_object(self, data, **kwargs):
        name = data.pop('name')
        return name, KafkaSource(source_type=SourceType.KAFKA, **data)


class GreenplumSourceSchema(Schema):
    address = fields.Str(description='Адрес', required=True, example='greenplum:5432')
    db_name = fields.Str(description='Название БД', required=True, example='postgres')
    user = fields.Str(description='Пользователь', required=True, example='gpadmin')
    password = fields.Str(description='Пароль', required=True, example='123456')
    table = fields.Str(description='Название таблицы', required=True, example='balances')
    id_column = fields.Str(description='Колонка id', required=True, example='id')
    offset_column = fields.Str(description='Колонка изменений', required=True, example='updated_at')
    schema = fields.Dict(
        keys=fields.Str(),
        values=fields.Str(),
        description='JSON-схема [Поле - тип]',
        required=True,
        example=json.dumps(
            {
                'number': SchemaFieldType.INT.value,
                'balance': SchemaFieldType.INT.value,
            },
            indent=4,
        ),
    )

    @post_load
    def make_object(self, data, **kwargs):
        return GreenplumSource(source_type=SourceType.GREENPLUM, **data)


class PostGreenplumSourceSchema(GreenplumSourceSchema):
    name = fields.Str(description='Уникальное название', required=True, example='balances')

    @post_load
    def make_object(self, data, **kwargs):
        name = data.pop('name')
        return name, GreenplumSource(source_type=SourceType.GREENPLUM, **data)
