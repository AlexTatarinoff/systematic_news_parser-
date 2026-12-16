# %% [code]
# -*- coding: utf-8 -*-
# поправил размер тайтла для брифов - 255 внезапно оказалось мало на нескольких десятках тыщщ статей

import time
import math
import random
import requests
import json
import numpy as np
import pandas as pd
from pathlib import Path
import psycopg2
import re
import sys
import traceback

from datetime import datetime, date, timezone, timedelta
from pathlib import Path
from psycopg2.extras import execute_values

import config

# поднимаемся на ступень выше и добавляем её в пути поиска модулей
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))


#|%%%%%%%%%%%%%%%%%%%%%%%%%%| ПАРАМЕТРЫ БД |%%%%%%%%%%%%%%%%%%%%%%%%%%|

# ТАБЛИЦЫ БУДУТ СОЗДАВАТЬСЯ В БД С ИМЕНЕМ "NAME" ИЗ ФАЙЛА .enc, не NAME_ALL_ARTS!

# фактически - выбор БД
DB_CHOICE = config.CURRENT_DB_ALIAS  # 'popular' (дефолт)
DB_PARAMS = config.get_db_params(DB_CHOICE)

# имена всех таблиц
TABLE_NAME_NEWS = config.TABLE_NAME_NEWS
TABLE_NAME_ARTICLES = config.TABLE_NAME_ARTICLES
TABLE_NAME_FULL_ARTICLES = config.TABLE_NAME_FULL_ARTICLES
TABLE_NAME_BLOGS = config.TABLE_NAME_BLOGS
TABLE_NAME_AUTHORS = config.TABLE_NAME_AUTHORS
TABLE_NAME_TAGS = config.TABLE_NAME_TAGS
TABLE_NAME_CHANNELS = config.TABLE_NAME_CHANNELS
TABLE_NAME_FAILED_LINKS = config.TABLE_NAME_FAILED_LINKS
TABLE_NAME_LAUNCHES = config.TABLE_NAME_LAUNCHES

FRESH_START = config.FRESH_START

# путь к предопределённым айди каналов (если не FRESH_START,
#   будем считывать отсюда и заливать в новую БД)
START_CHANNELS_PATH = config.START_CHANNELS_PATH
START_TAGS_PATH = config.START_TAGS_PATH

#|%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%|

print(START_TAGS_PATH)

print(chtoby_ne_zaterlo_db!)

# функции пригодятся для инит.скрипта, в котором будут создаваться таблички в БД!
def create_channels_table(db_params, table_name):
    '''
    Создаём таблицу для каналов (видов спорта)
    '''
    try:
        conn = psycopg2.connect(**db_params)
        cursor = conn.cursor()

        query = f"""
            CREATE TABLE IF NOT EXISTS {table_name} (
            channel_id   smallint PRIMARY KEY,
            channel_name varchar(50) NOT NULL
            );
        """
        cursor.execute(query)
        print(f'Таблица с каналами (видами спорта) {table_name} успешно создана')
        conn.commit()
    except Exception as e:
        print(f"не удалось создать таблицу {table_name}. Произошла ошибка: {e}")
        if conn:
            conn.rollback()
        return False
    finally:
        if 'cursor' in locals(): cursor.close()
        if 'conn' in locals(): conn.close()
    return True

# --- таблица для недоступных при парсинге ссылок ---

def create_failed_links_table(db_params, table_name):
    '''
    Создаём таблицу для ссылок, которые оказались недоступны при парсинге.
    Это нужно для того, чтобы не долбиться в них бесконечно, если статью прост.
        удалили между работой парсера брифов и парсера полных текстов.

    - таблица failed_links
    - url
    - responce - посл. ответ сервера
    - last_tried - когда посл. раз пытались достучаться
    - total_tries - общее кол-во попыток захода

    '''
    try:
        conn = psycopg2.connect(**db_params)
        cursor = conn.cursor()

        query = f"""
            CREATE TABLE IF NOT EXISTS {table_name} (
            id BIGSERIAL PRIMARY KEY,
            url text NOT NULL,
            response smallint,
            last_tried TIMESTAMPTZ NOT NULL DEFAULT now(),
            total_tries smallint NOT NULL DEFAULT 1,
            UNIQUE (url)
            );
        """
        cursor.execute(query)
        print(f'Таблица для недоступных ссылок {table_name} успешно создана')
        conn.commit()
    except Exception as e:
        print(f"не удалось создать таблицу {table_name}. Произошла ошибка: {e}")
        if conn:
            conn.rollback()
        return False
    finally:
        if 'cursor' in locals(): cursor.close()
        if 'conn' in locals(): conn.close()
    return True

# --- создаём таблицу результатов запусков наших скриптов ---

def create_launches_table(db_params, table_name):
    '''
    Создаём таблицу для записи краткого итога работы скриптов - ок или нет,
        дату запуска, сколько статей\брифов парсили

    - таблица
    - script_name - название запускаемого скрипта
    - launch_date - когда запускали
    - is_success - успешно ли всё прошло
    - items_num - сколько брифов\статей парсили
    '''
    try:
        conn = psycopg2.connect(**db_params)
        cursor = conn.cursor()

        query = f"""
            CREATE TABLE IF NOT EXISTS {table_name} (
            id BIGSERIAL,
            script_name text NOT NULL,
            launch_date TIMESTAMPTZ NOT NULL DEFAULT now(),
            is_success bool,
            items_num smallint NOT NULL)
        """
        cursor.execute(query)
        print(f'Таблица для логирования результатов запусков {table_name} успешно создана')
        conn.commit()
    except Exception as e:
        print(f"не удалось создать таблицу {table_name}. Произошла ошибка: {e}")
        if conn:
            conn.rollback()
        return False
    finally:
        if 'cursor' in locals(): cursor.close()
        if 'conn' in locals(): conn.close()
    return True


# --- создаём основную массу таблиц, ну вот так исторически вышло ---

def create_all_tables(db_params):
    '''
    Создаём основные таблицы... ну и все, на самом деле. не стал вытаскивать 3 штуки из сущ.
    функций, вызывал их в конце отдельно
    '''

    try:
        conn = psycopg2.connect(**db_params)
        cursor = conn.cursor()

# -1- articles_briefs -----
        query = f'''
        CREATE TABLE IF NOT EXISTS {TABLE_NAME_ARTICLES} (
            "article_id" bigint,
            "published_at" timestamp with time zone NOT NULL,
            "title" varchar(512) NOT NULL,
            "authors_id" jsonb,
            "blog_id" integer,
            "channel_id" smallint,
            "url" text,
            "has_full_text" boolean DEFAULT false,
            "inaccessible" boolean DEFAULT false NOT NULL,
            CONSTRAINT "articles_pkey" PRIMARY KEY("article_id")
        );
        '''
        cursor.execute(query)
        print(f'Таблица краткой информации о статьях (таблица брифов) articles_briefs успешно создана')
        conn.commit()

# -2- tags -----
        query = f'''
        CREATE TABLE IF NOT EXISTS {TABLE_NAME_TAGS} (
            "tag_id" serial PRIMARY KEY,
            "tag_name" varchar(255) NOT NULL,
            "tag_url" varchar(500) CONSTRAINT "tags_tag_url_key" UNIQUE,
            "tag_image_url" varchar(500),
            "eng_name" text,
            "entity" text,
            "sport" text
        );
        '''
        cursor.execute(query)
        print(f'Таблица для тэгов tags успешно создана')
        conn.commit()

# -3- article_tags_mapping, создаётся только после брифов и тэгов  -----
        query = '''
        CREATE TABLE IF NOT EXISTS "article_tags_mapping" (
            "article_id" bigint,
            "tag_id" integer,
            CONSTRAINT "article_tags_mapping_pkey" PRIMARY KEY("article_id","tag_id")
        );
        -- усложнение от иишки, запросил только ради того, чтобы не падал скрипт, если запускали на частично созданном
        -- Внешние ключи: у ADD CONSTRAINT нет IF NOT EXISTS,
        -- поэтому проверяем наличие связи через pg_constraint
        DO $$
        BEGIN
            IF NOT EXISTS (
                SELECT 1 FROM pg_constraint
                WHERE conname = 'article_tags_mapping_article_id_fkey'
                AND conrelid = 'article_tags_mapping'::regclass
            ) THEN
                ALTER TABLE "article_tags_mapping"
                    ADD CONSTRAINT "article_tags_mapping_article_id_fkey"
                    FOREIGN KEY ("article_id") REFERENCES "articles_briefs"("article_id")
                    ON DELETE CASCADE;
            END IF;

            IF NOT EXISTS (
                SELECT 1 FROM pg_constraint
                WHERE conname = 'article_tags_mapping_tag_id_fkey'
                AND conrelid = 'article_tags_mapping'::regclass
            ) THEN
                ALTER TABLE "article_tags_mapping"
                    ADD CONSTRAINT "article_tags_mapping_tag_id_fkey"
                    FOREIGN KEY ("tag_id") REFERENCES "tags"("tag_id")
                    ON DELETE CASCADE;
            END IF;
        END $$;
        '''
        cursor.execute(query)
        print(f'Таблица связей статья-тэг article_tags_mapping успешно создана')
        conn.commit()

# -4- articles_content - основная, "полная" инфа по статьям -----
        query = f'''
        CREATE TABLE IF NOT EXISTS {TABLE_NAME_FULL_ARTICLES} (
            "article_id" bigint PRIMARY KEY,
            "full_text" text NOT NULL,
            "tags" jsonb,
            "chars_count" integer,
            "words_count" smallint,
            "images_count" smallint DEFAULT 0,
            "images_urls" jsonb
        );
        '''
        cursor.execute(query)
        print(f'Таблица для "полной" инфы по статьям articles_content успешно создана')
        conn.commit()

# -5- authors - инфа по авторам -----
        query = f'''
        CREATE TABLE IF NOT EXISTS {TABLE_NAME_AUTHORS} (
            "authors_id" bigint PRIMARY KEY,
            "name" text
        );
        '''
        cursor.execute(query)
        print(f'Таблица для информации по авторам authors успешно создана')
        conn.commit()

# -6- blogs - инфа по блогам -----
        query = f'''
        CREATE TABLE IF NOT EXISTS {TABLE_NAME_BLOGS} (
            "blog_id" bigint PRIMARY KEY,
            "blog_slug" varchar(50) NOT NULL,
            "blog_url" varchar(255) NOT NULL,
            "blog_creator" bigint,
            "blog_name" varchar(50),
            "channel_id" smallint
        );
        '''
        cursor.execute(query)
        print(f'Таблица для информации по блогам blogs успешно создана')
        conn.commit()

# -7- news - таблица с новостями, здесь полный текст и краткая инфа в одном ---
        query = f'''
        CREATE TABLE IF NOT EXISTS {TABLE_NAME_NEWS} (
            "id" bigint PRIMARY KEY,
            "title" text NOT NULL,
            "text" text,
            "tags" jsonb,
            "url" text,
            "published_at" timestamp,
            "source" varchar(100),
            "author_id" bigint
        );
        '''
        cursor.execute(query)
        print(f'Таблица для новостей news успешно создана')
        conn.commit()

# -8- news_tags_mapping, таблица для соответствий новость-тэги  -----
        query = '''
        CREATE TABLE IF NOT EXISTS "news_tags_mapping" (
            "news_id" bigint,
            "tag_id" integer,
            CONSTRAINT "news_tags_mapping_pkey" PRIMARY KEY("news_id","tag_id")
        );
        -- и тут усложнение от иишки, запросил только ради того, чтобы не падал скрипт, если запускали на частично созданном
        DO $$
        BEGIN
            IF NOT EXISTS (
                SELECT 1 FROM pg_constraint
                WHERE conname = 'news_tags_mapping_news_id_fkey'
                AND conrelid = 'news_tags_mapping'::regclass
            ) THEN
                ALTER TABLE "news_tags_mapping"
                    ADD CONSTRAINT "news_tags_mapping_news_id_fkey"
                    FOREIGN KEY ("news_id") REFERENCES "news"("id")
                    ON DELETE CASCADE;
            END IF;

            IF NOT EXISTS (
                SELECT 1 FROM pg_constraint
                WHERE conname = 'news_tags_mapping_tag_id_fkey'
                AND conrelid = 'news_tags_mapping'::regclass
            ) THEN
                ALTER TABLE "news_tags_mapping"
                    ADD CONSTRAINT "news_tags_mapping_tag_id_fkey"
                    FOREIGN KEY ("tag_id") REFERENCES "tags"("tag_id")
                    ON DELETE CASCADE;
            END IF;
        END $$;
        '''
        cursor.execute(query)
        print(f'Таблица связей новость-тэг news_tags_mapping успешно создана')
        conn.commit()

        success = True
# -9- Создание таблицы с каналами - в основных д.б, но не стал править то, что уже закинул в отд. функции
        if not create_channels_table(db_params, TABLE_NAME_CHANNELS):
            print("КРИТИЧНО: Таблица с каналами (видами спорта, если в общем) channels - НЕ создана")
            success = False

# -10- Создание таблицы для недоступных ссылок
        if not create_failed_links_table(db_params, TABLE_NAME_FAILED_LINKS):
            print("КРИТИЧНО: Таблица для недоступных ссылок failed_links - НЕ создана")
            success = False

# -11- Создание таблицы для простого лога запусков
        if not create_launches_table(db_params, TABLE_NAME_LAUNCHES):
            print("КРИТИЧНО: Таблица для простого лога запусков scripts_launches - НЕ создана")
            success = False

    except Exception as e:
        print(f"! Возникли проблемы в создании одной из основных таблиц: {e}")
        if conn:
            conn.rollback()
        return False
    finally:
        if 'cursor' in locals(): cursor.close()
        if 'conn' in locals(): conn.close()

    return success

"""#### Заполнение таблицы с каналами (видами спорта)

Обязательно, если хотим сохранить консистентность с имеющимися БД от этого же парсера (чтобы везде 1 значило футбол, а 10 - теннис). Если БД новая, можно скипнуть и создавать свой собственный маппинг id - имя_канала :)

"""

def fill_channels_table(channels_path, db_params, table_name):
    '''
    Заливаем в табличку каналов предопределённые соответствия
    айди - название канала
    '''

    print(f'Заполняем таблицу с каналами {table_name} сохранённой информацией')
    try:
        with open(channels_path, 'r', encoding='utf-8') as f:
            channels_from_file = json.load(f)
        print('Данные по каналам считаны из файла.')
    except Exception as e:
        print(f'Не удалось считать файл с каналами {channels_path}, ошибка: {e}')

    try:
        conn = psycopg2.connect(**db_params)
        cursor = conn.cursor()
        # стираем то, что было в таблице, так проще
        cursor.execute(f'DELETE FROM "{table_name}"')
        # подг. тьюплы для вставки в таблицу
        data_to_insert = [(item['channel_id'], item['channel_name']) for item in channels_from_file]
        query = f"""
            INSERT INTO {table_name}
            (channel_id, channel_name)
            VALUES %s
        """
        execute_values(cursor, query, data_to_insert)

        print(f'Данные по каналам успешно вставлены в таблицу {table_name}')
        conn.commit()
    except Exception as e:
        print(f"не удалось вставить данные по каналам в таблицу {table_name}. Произошла ошибка: {e}")
        if conn:
            conn.rollback()
        return False
    finally:
        if 'cursor' in locals(): cursor.close()
        if 'conn' in locals(): conn.close()
    return True

# аналогично каналам, по тэгам существует уже напарсенная инфа...

def fill_tags_table(tags_path, db_params, table_name):
    '''
    Заливаем в табличку тэгов уже существующую инфу по тэгам айди,урл, англ.название, картинка и т.д.
    Берём такую инфу из джсона по адресу tags_path.
    Поля в джсоне (ровно такие же, как в таблице tags):
    tag_id, tag_name, tag_url, tag_image_url, eng_name, entity, sport
    '''

    print(f'Заполняем таблицу для тэгов {table_name} сохранённой информацией')
    try:
        with open(tags_path, 'r', encoding='utf-8') as f:
            tags_from_file = json.load(f)
        print(f'Данные по тэгам считаны из файла, количество тэгов {len(tags_from_file)}')
        # display(tags_from_file)
    except Exception as e:
        print(f'Не удалось считать файл с каналами {tags_path}, ошибка: {e}')

    try:
        conn = psycopg2.connect(**db_params)
        cursor = conn.cursor()
        # стираем то, что было в таблице, так проще
        cursor.execute(f'DELETE FROM "{table_name}"')
        # подг. тьюплы для вставки в таблицу
        data_to_insert = [tuple(tag.values()) for tag in tags_from_file]
        # и забираем названия полей
        tags_keys  = list(tags_from_file[0].keys())
        table_columns = ", ".join(tags_keys)

        query = f"""
            INSERT INTO {table_name}
            ({table_columns})
            VALUES %s
        """
        execute_values(cursor, query, data_to_insert)

        print(f'Данные по тэгам успешно вставлены в таблицу {table_name}')
        conn.commit()
    except Exception as e:
        print(f"не удалось вставить данные по тэгам в таблицу {table_name}. Произошла ошибка: {e}")
        if conn:
            conn.rollback()
        return False
    finally:
        if 'cursor' in locals(): cursor.close()
        if 'conn' in locals(): conn.close()
    return True

# вот тут поехали всё создавать!

creation_results = create_all_tables(DB_PARAMS)

if creation_results:
    # дальше надо залить в таблицу каналов связи айди-канал И ТЭГИ! ТЭГИ ЗАБЫЛ СПЕРВА :)
    #   эта связь произвольная и не от спортса, она нужна только если уже пользовался
    #   парсером и в других БД есть статьи, с которыми надо подд. консистентность.
    #   Если парсер стартует полностью с нуля, можно пропустить
    if not FRESH_START:
        fill_channels_table(START_CHANNELS_PATH, DB_PARAMS, TABLE_NAME_CHANNELS)
        fill_tags_table(START_TAGS_PATH, DB_PARAMS, TABLE_NAME_TAGS)
    else:
        print('''
    Выбран режим FRESH_START, поэтому:
    - таблица соответствия id-канал будет заполняться "с нуля"
    - таблица с тэгами тоже будет заполняться "с нуля"
        ''')
    print(f'\n☑ Все необходимые таблицы в базе данных {DB_PARAMS.get('database')} успешно созданы! Можно запускать парсеры :)')

else:
    print('\n☒ Создание таблиц для базы данных завершилось с ошибкой, увы.')