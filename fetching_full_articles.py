# %% [code]
# %% [code] {"jupyter":{"outputs_hidden":false},"execution":{"iopub.status.busy":"2026-12-03T04:35:46.347494Z","iopub.execute_input":"2026-12-03T04:35:46.347852Z","iopub.status.idle":"2026-12-03T04:35:46.353934Z","shell.execute_reply.started":"2026-12-03T04:35:46.347829Z","shell.execute_reply":"2026-12-03T04:35:46.352399Z"}}
# 4.12 джсон->Kaggle: убрали код с !kaggle, потому что падает при импорте
# 3.12 7:30 сохраняем джсон в датасет на кэггл, если беда с БД
# 3.12 читаем из конфига
# 2.12 23:45 возможность выбора бд при запуске скрипта извне
# 2.12 синхронизаиия тэгов в БД, если у нас их две...

# %% [code] {"jupyter":{"outputs_hidden":false},"execution":{"iopub.status.busy":"2026-12-03T04:35:46.907665Z","iopub.execute_input":"2026-12-03T04:35:46.908018Z","iopub.status.idle":"2026-12-03T04:36:23.299873Z","shell.execute_reply.started":"2026-12-03T04:35:46.907993Z","shell.execute_reply":"2026-12-03T04:36:23.298600Z"}}
# Скрипт для собирания полных данных из статей блогов (полный текст, тэги)

import time
import math
import random
import requests
import json
import re
import os
import sys
import shutil

import pandas as pd
import numpy as np
import psycopg2
import traceback
import subprocess

import config

from bs4 import BeautifulSoup
from datetime import datetime, date, timezone
from psycopg2.extras import execute_values
from kaggle_secrets import UserSecretsClient

from db_functions import (
    update_launches_table,
    get_last_n_urls,
    
)

# |%%%%%%%%%%%%%%%%%%%%%%%%%%| ПАРАМЕТРЫ БД |%%%%%%%%%%%%%%%%%%%%%%%%%%|

# забираем параметры дефолтной БД (также будет возможность переопределить их из main)
DB_CHOICE = config.CURRENT_DB_ALIAS  # 'popular' (дефолт)
DB_PARAMS = config.get_db_params(DB_CHOICE)

TABLE_NAME_ARTICLES = config.TABLE_NAME_ARTICLES
TABLE_NAME_BLOGS = config.TABLE_NAME_BLOGS
TABLE_NAME_FULL_ARTICLES = config.TABLE_NAME_FULL_ARTICLES
TABLE_NAME_TAGS = config.TABLE_NAME_TAGS
TABLE_NAME_FAILED_LINKS = config.TABLE_NAME_FAILED_LINKS
TABLE_NAME_LAUNCHES = config.TABLE_NAME_LAUNCHES

# |%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%|


# |%%%%%%%%%%%%%%%%%%%%%%%%%% ПАРАМЕТРЫ ПАРСЕРА %%%%%%%%%%%%%%%%%%%%%%%%%%|

headers = config.FullArtParser.headers
ARTICLES_TO_FETCH = config.FullArtParser.ARTICLES_TO_FETCH
FAILED_LINKS_TRIES = config.FullArtParser.FAILED_LINKS_TRIES
SAVING_RESULTS_PATH = config.SAVING_RESULTS_PATH

# |%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%|


# =-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-= #
#   ------------  D B   F U N C T I O N S  --------------   #
# =-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-= #

# эта штука пригодится и в других скриптах-парсерах...
def saving_to_kaggle(fname, dataset_id):
    '''
    Пока парсер крутится на Кэггл, нужны особые меры, 
    чтобы сохраняемый в случае проблем json не исчезал...
    ...записываем его в псевдодатасет! (не заморачивался особ, главн. механику взял у иишки)
    '''
    
    upload_dir = "/kaggle/working/to_upload"
    print(f'\nЗаписываем (добавляем) файл {fname} в датасет на Kaggle')
    
    try:
        # Авторизация через Kaggle Secrets
        user_secrets = UserSecretsClient()
        os.environ['KAGGLE_USERNAME'] = user_secrets.get_secret("KAGGLE_USERNAME")
        os.environ['KAGGLE_KEY'] = user_secrets.get_secret("KAGGLE_KEY")
        
        # Очищаем временную папку, если она осталась с прошлого запуска
        if os.path.exists(upload_dir):
            shutil.rmtree(upload_dir)
        os.makedirs(upload_dir, exist_ok=True)
        
        # Скачиваем все существующие файлы из датасета в upload_dir
        # !kaggle datasets download -d {dataset_id} -p {upload_dir} --unzip
        # 3. Скачиваем существующие файлы из датасета в upload_dir (без !kaggle, потому что оно упадёт при импорте в оркестратор...)
        subprocess.run(
            ["kaggle", "datasets", "download", "-d", dataset_id, "-p", upload_dir, "--unzip"],
            check=True,
        )
        
        # Копируем туда же  новый файл (если имена совпадут — он обновится)
        shutil.copy(f"/kaggle/working/{fname}", f"{upload_dir}/{fname}")
        
        # Создаем файл метаданных
        metadata = {
            "title": "Saved_from_parser",
            "id": dataset_id,
            "licenses": [{"name": "CC0-1.0"}],
        }
        with open(f"{upload_dir}/dataset-metadata.json", "w") as f:
            json.dump(metadata, f)
        
        # Загружаем все файлы обратно как новую версию
        # !kaggle datasets version -p {upload_dir} -m "Added {fname}" --dir-mode zip
        # аналогично, убрали !кэггл
        subprocess.run(
            [
                "kaggle",
                "datasets",
                "version",
                "-p",
                upload_dir,
                "-m",
                f"Added {fname}",
                "--dir-mode",
                "zip",
            ],
            check=True,
        )
        print('\nУспешно добавили файл в датасет на Kaggle!')
        
    except Exception as e:
        print(f'Возникли проблемы при сохранении файла {fname} на Кэггл. Ошибка: {e}')
        err_text = traceback.format_exc() # трассировка до ошибки
        print(f"Подробнее:\n{err_text}")


# костыльная функция, чтобы апдейтить одновременно 2 БД
def tags_sync(new_tags, new_tags_query):

    # а здесь определим имя бд, в которую НЕ пишем сейчас данные
    opposite_db_alias = [item for item in config.DB_CHOICES.keys() if DB_CHOICE not in item]
    DB_PARAMS_OPPOSITE = config.get_db_params(opposite_db_alias[0])
    
    try:
        conn = psycopg2.connect(**DB_PARAMS_OPPOSITE)
        cursor = conn.cursor()
        execute_values(cursor, new_tags_query, new_tags)
        inserted_tids = [row for row in cursor]
        conn.commit()
    # если здесь упали - самое вероятное, что второй БД нет (некот. возм. отсутствия связи таки сохраняется...)    
    except Exception as e:
        traceback.print_exc()
    finally:
        if 'cursor' in locals(): cursor.close()
        if 'conn' in locals(): conn.close()           
    return inserted_tids


# ----- Вытащил проверку тэгов на новизну и добавление их в отд. функцию, больно здоровая выходит -----

def AddingNewTags(tags_json, db_params):
    """
    Определяем, есть ли среди присланных тэгов новые (напом., в "тэге" 3 составляющих -
    имя, урл, урл картинки, уник определяется урлом), и вносим в таблицу, если естьчо.
    На вход: список из тьюплов словарей - тэгов (в виде джсона), т.е. ({тут тэги статьи}, )
    На выходе: айдишники добавленных тэгов or ничего or False если были траблы
    """

    # START --- под-функция для сплитования урла тэга -----
    def splitting_tag_url(url) -> tuple:
        """
        разбиваем урл тэга (стандартно на спортсе выглядит как
        'football/club/diyarbak-r-buyuksehir-belediyespor/')
        на 3 части: имя, тип сущности, вид спорта
        Возвращаем: тьюпл сих вещей или все Ноны
        """
        
        url_parts = re.findall(r'[^/]+', url)
        eng_name, entity_type, entity_sport = None, None, None
        if not url_parts:
            print(f'ВАЖНО: не сумели выделить части из урла тэга {url}')
            return (None, None, None)
        if len(url_parts) < 3:
            return (None, None, None)
        # наивно предполагаем, что в таком случае изменения будут в начале, а не с конца, и не меняем структуру ответа
        if len(url_parts) > 3:
            print(f'''ВАЖНО: Структура урла для тэгов, прописанная в вёрстке статей, изменилась,
            частей между слэшами больше трёх и они м.б. выделены неправильно. УРЛ: {url}')
            ''')

        eng_name = url_parts[-1]
        entity_type = url_parts[-2]
        entity_sport = url_parts[-3]
        return (eng_name, entity_type, entity_sport)
    # END --- под-функция для сплитования урла тэга -----

    try:
        conn = psycopg2.connect(**db_params)
        cursor = conn.cursor()
        print('Успешно подключились к БД для работы над тэгами.')
        # определение новых тэгов. дюже сложный sql, не стал возиться с pandas и попросил Иишку, как сделать в sql:)
            # Запрос, который найдет только те теги, которых еще НЕТ в таблице tags
        find_new_tags_query = f"""
            WITH incoming_json AS (
                -- 1. Принимаем пачку данных из Python в виртуальную таблицу data_source
                SELECT t_json::JSONB AS raw_json
                FROM (VALUES (%s::TEXT)) AS data_source (t_json)
            ),
            expanded_tags AS (
                -- 2. «Распаковываем» массивы тегов во множество строк (как explode в Pandas)
                SELECT
                    (jsonb_array_elements(raw_json)->>'tag_name') AS name,
                    (jsonb_array_elements(raw_json)->>'tag_url') AS url,
                    (jsonb_array_elements(raw_json)->>'tag_img') AS img
                FROM incoming_json
            )
            -- 3. Делаем LEFT JOIN со справочником tags по URL.
            -- Если в БД тега нет, t.tag_id вернет NULL — это и есть наши "новички"!
            SELECT DISTINCT eth.name, eth.url, eth.img
            FROM expanded_tags AS eth
            LEFT JOIN {TABLE_NAME_TAGS} AS t ON t.tag_url = eth.url
            WHERE t.tag_id IS NULL -- Фильтруем: только те, которых нет в базе
        """

        execute_values(cursor, find_new_tags_query, tags_json)

        # Забираем только новые теги, которых нет в справочнике
        new_tags_found = cursor.fetchall()
        if new_tags_found:
            print(f"...найдены новые тэги в количестве: {len(new_tags_found)}")
            print("...пример тега:", new_tags_found[0][0])

            # добавляем к тьюплу с инфой по новому тэгу инфу, взятую из его урла!
            expanded_new_tags = [item + splitting_tag_url(item[1]) for item in new_tags_found]

            # фух, всё, теперь можно заносить в БД
            add_new_tags_query = f'''
                INSERT INTO {TABLE_NAME_TAGS}
                (
                    tag_name, tag_url, tag_image_url, eng_name, entity, sport
                )
                VALUES %s
                ON CONFLICT (tag_url) -- по идее, быть не должно, мы ж только что уникальные отфильтровали...
                DO NOTHING
                RETURNING tag_id; -- ID тэгов, которые вставились
            '''
            execute_values(cursor, add_new_tags_query, expanded_new_tags)
            inserted_tids = [row for row in cursor]

            conn.commit()
            # костыльная функция, чтобы апдейтить одновременно 2 БД, если вторая есть (чтобы id тэгов не расходились)
            tags_sync(expanded_new_tags, add_new_tags_query)
            print('...новые тэги внесены в БД, айдишники им назначены!')
        else:
            return

    except Exception as e:
        print(f"Проблемы при поиске\добавлении новых тэгов в спарсенной информации. Ошибка: {e}")
        return False
    finally:
        if 'cursor' in locals(): cursor.close()
        if 'conn' in locals(): conn.close()

    return inserted_tids
    

# ----- запись данных из "полных" статей в БД -----

def SavingFullArticles_DB(fetched_articles, db_params, table_name):
    '''
    а) записываем полные данные статей в БД
    б) в табл. брифов проставляем флаг обработанности вставленных статей
       на выходе: список айдишников статей, которые мы залили в таблицу. Если новых не добавлено
       - будет пустой список
    '''
    # --------- поиск НОВЫХ ТЭГов ------------
    # если уже тут проблемы - остальное вносить не надо, будем выходить

    # тэги у нас в 4-ом айтеме присылаемой инфы. разворачиваем так, чтобы
    # каждый тэг был в собственном тьюпле, из какой статьи он - не важно
    tags_to_check = [(item[4], ) for item in fetched_articles if item[4]]  # на этом этапе пустые тэги надо выкинуть

    try:
        conn = psycopg2.connect(**db_params)
        cursor = conn.cursor()
        print(f"Успешно подключились к БД для записи статей в таблицу {table_name}")

        # --------- МАТЧИМ каждый ТЭГ с айди статьи и заносим в кросс-таблицу ------------
        if len(tags_to_check) > 0:  # случай с нулём тэгов предусмотрели. очень маловероятно, ну да ок
            # если всё норм, в след. переменной будет список вставленных id_tags или пустой лист (нет новых тэгов), False там м.б. только в случае траблов
            is_tag_ok = AddingNewTags(tags_to_check, db_params=db_params)
            if is_tag_ok == False:
                print('КРИТИЧНО: Возникли проблемы в процессе проверки тэгов на новизну, все данные по статьям добавлены не будут')
                return False
            # тоже суровый sql, повозился сам, да спросил у иишки...
            tag_article_linking_query = '''
                WITH data_source AS (
                    SELECT article_id, t_json::JSONB AS raw_json
                    FROM (VALUES %s) AS ds (article_id, full_text, chars_count, words_count, t_json, images_count, images_urls)
                ),
                expanded_tags AS (
                    SELECT
                        ds.article_id,
                        j->>'tag_name' AS name,
                        j->>'tag_url'  AS url,
                        j->>'tag_img'  AS img
                    FROM data_source AS ds
                    CROSS JOIN LATERAL jsonb_array_elements(ds.raw_json) AS j
                )
                INSERT INTO article_tags_mapping (article_id, tag_id)
                SELECT DISTINCT
                    eth.article_id,
                    t.tag_id
                FROM expanded_tags AS eth
                JOIN tags AS t ON t.tag_url = eth.url
                ON CONFLICT (article_id, tag_id) DO NOTHING
                RETURNING article_id, tag_id;
                '''
            tags_ids = execute_values(cursor, tag_article_linking_query, fetched_articles, fetch=True)                
            tags_results = [row[0] for row in tags_ids]
            print(f'...вставлено {len(tags_results)} соответствий |id_статьи-id_тэга| в таблицу связей.')
            
        else:
            print('''
ВНИМАНИЕ: в присланных данных тэгов нет вообще, обрабатывать ничего не нужно.
Если парсилось несколько статей, это сигнал проверить парсер: отсутствие тэгов в неск. статьях подряд маловероятно!
''')
        # ------------ ВСТАВКА непосредственно, самое простое :) ---------------
        #  upd.4.12 по факту нам не нужны джсоны с тэгами в таблице, если пред. этап отработал - инфа о соотв. id статьи-тэг сохранена. Но я уже сделал Анализатор под такую структуру, пока не буду переделывать...
        query = f"""
            INSERT INTO {table_name} (
                article_id, full_text, chars_count, words_count, tags, images_count, images_urls
            )
            VALUES %s
            ON CONFLICT (article_id)
            DO NOTHING
            RETURNING article_id; -- База вернет ID только тех строк, которые РЕАЛЬНО вставились
        """
        inserted_rows = execute_values(cursor, query, fetched_articles, fetch=True)
        inserted_ids = [row for row in inserted_rows]

        print(f"Всего пришло записей: {len(fetched_articles)}. Вставлено новых записей: {len(inserted_ids)}")

# -- вставили! ТЕПЕРЬ НУЖНО ОТМЕТИТЬ В ТАБЛИЦЕ БРИФОВ ЭТИ ID КАК СОХРАНЁННЫЕ! ----
# апд. сперва изменял флаг has_full_text только у inserted_ids. МИНУС в том, что если уже оказалась статья в сохранённых, то флаг её не будет меняться,
# ибо айди не будет в inserted_ids... как такое возможно: может происходить при тестовых, ручных добавлениях в бд, при добавлении данных из джсона _вне этого_ парсера... поэтому просто все айдишники пришедшие отмечаем, так надёжнее
        all_incoming_ids = [(post[0],) for post in fetched_articles]

        if all_incoming_ids:
            print('Изменяем флаг обработки в таблице брифов статей...')
            query = f'''
            UPDATE articles_briefs AS b
            SET has_full_text = TRUE
            FROM (VALUES %s) AS data_source (t_id)
            WHERE b.article_id = data_source.t_id::BIGINT;
            '''
            execute_values(cursor, query, all_incoming_ids)
        else:
            print('Новых статей не было, в таблице брифов апдейтить нечего...')

        # проводим и вставку, и обновление флагов
        conn.commit()

    # любые проблемы с записью в БД приведут сюда. поэтому здесь нужно выдавать какой-то возвращаемый флаг о проблемах - просто пустой список не пойдёт, ведь он значит также, что просто не было новых статей...
    # ... а, придумал! можно спрашивать, какой тип того, что нам вернулось: если список, то всё Ок, если boolean - надо включить запасной план, ведь с бд не получилось...
    except Exception as e:
        print(f"Произошла ошибка: {e}")
        if conn:
            conn.rollback()
        return False

    finally:
        if 'cursor' in locals(): cursor.close()
        if 'conn' in locals(): conn.close()

    return [id[0] for id in inserted_ids]


# --- заносим недоступные урлы в табличку, считаем и размечаем как "совсем мёртвые", если надо ---

def updating_failed_links(dlinks, db_params, table_name):
    '''
    Обновляем мёртвые ссылки в соотв. табличке, и если они "мертвы" уже больше N раз,
        вычёркиваем их из списка актуальных брифов для парсинга
    НА ВХОД:
    dlinks - тьюплы вида (урл, ответ сервера)
    '''

    try:
        conn = psycopg2.connect(**db_params)
        cursor = conn.cursor()

        # last_tried, total_tries - есть дефолтные, поэтому можно не задавать
        # СХЕМА ПРОСТАЯ:
        # 1. вставляем "мёртвые" ссылки, при совпадениях увеличиваем счётчик попаданий (сколько раз уже урл был недоступен)
        # 2. проверяем, не слишком ли долго ссылка не работает? если да, то убираем её из доступных...

        query = f'''
        WITH ins AS (
            INSERT INTO {table_name} (url, response)
            VALUES %s
            ON CONFLICT (url) DO UPDATE
            SET response    = EXCLUDED.response,
                last_tried  = now(),
                total_tries = {table_name}.total_tries + 1
            RETURNING url, total_tries
        )
            UPDATE {TABLE_NAME_ARTICLES} a
            SET inaccessible = TRUE
            FROM ins
            WHERE a.url = ins.url
            AND ins.total_tries > {FAILED_LINKS_TRIES}
            RETURNING ins.url;
        '''
        execute_values(cursor, query, dlinks)
        q_results = [row for row in cursor]
        # если в результатах не пусто, значит, нашлись регулярно мёртвые урлы...
        if len(q_results) > 0:
            for bad_url in q_results:
                print(f'...урл {bad_url[0]} был недоступен больше {FAILED_LINKS_TRIES} раз. Он отмечен как inaccessible в таблице {TABLE_NAME_ARTICLES} и не будет больше проверяться.')
        conn.commit()

    except Exception as e:
        print(f'Не удалось подключиться или выполнить запрос в БД, таблица {table_name}. Ошибка:\n {e}')
        return None
    finally: # при любом исходе - дверь за собой закрываем
        if 'cursor' in locals(): cursor.close()
        if 'conn' in locals(): conn.close()

    return q_results

def SavingFullArticles_JSON(fetched_articles, filename='full_articles_data'):
    '''
    Записывает напарсенное добро в джсончик, чтобы не пропало
    '''
    # обеспечиваем уникальное имя файла - даты-времени хватит )
    unique_suffix = datetime.now(config.MSK).strftime("%Y%m%d_%H%M%S")  
    fname = filename + '_' + unique_suffix + '.json'

    try:
        with open(fname, 'w') as f:
            json.dump(fetched_articles, f, ensure_ascii=False, indent=4)
        print(f'--- Данные успешно сохранены в файл {fname} ---')
    except Exception as e:
        print('КРИТИЧНО: Локально тоже не получилось сохранить спарсенные данные :(. Ошибка:', e)
        FailedToSave((fetched_articles[0][0], fetched_articles[-1][0]), 'Встряли после парсинга полных текстов статей из блогов')
    # для Кэггла просто сохранить в вых. папку недостаточно...
    saving_to_kaggle(fname, SAVING_RESULTS_PATH)        

def FailedToSave(first_last, msg='we have failed to save data...'):
    '''
    Эта функция вызывается _только_ если всё плохо при записи - не вышло сохранить в БД и не вышло
    сохранить локально в json.
    На входе - тьюпл из первого и посл. id в несохранённых данных.
    msg - сообщение, которое будем отсылать мне - можно прописать, откуда именно вызывали Функцию Адского Дня
    '''
    print('%'*60)
    print('Вас беспокоит ФУНКЦИЯ АДСКОГО ДНЯ! Если меня вызывали, значит, парсеры перестали работать или никак не получилось сохранить спарсенные данные...')
    print('Первый и последний id', first_last)
    print('Присланный комментарий:', msg)
    print('%'*60)
    return

def clean_parsed_text(text):
    text = " ".join(text.split())
    return text

def parse_fullarticle_page(bs_tree, art_url):
    '''
    берём статью в виде объекта beautiful soup и выбираем из него вкусное.
    на выходе: tuple из (полн.текст - строка, тэги - json, кол-во картинок - инт, урлы картинок - json)
    '''

    # -------  РАЗБИРАЕМ ТЕКСТ ------- #

    art_title = bs_tree.find('div', class_='document-header__title')
    if art_title:
        art_title = art_title.text
    else:
        print('ВАЖНО: при парсинге не найден заголовок статьи, проверьте класс div\'a')
        art_title = ''
            
    full_article = bs_tree.find('div', class_="post-body")

    if not full_article:
        print(f'ПРОВЕРИТЬ: возможно, критично. Полной статьи не обнаружено на странице {art_url}, пропускаем её')
        return None

    # разбираем весь текст по параграфам (.get_text() не юзаем, в новостях попадались карточки матчей)
    full_text_html = full_article.find_all('p', class_='sb-paragraph sb-paragraph--regular')
    
    if not full_text_html:
        print(f'ПРОВЕРИТЬ: возможно, критично. Параграфов полной статьи не обнаружено на странице {art_url}, пропускаем её')
        return None
    
    full_text = ''
    for paragraph in full_text_html:
        full_text += paragraph.text + ' '

    # отделяем заголовок (я поставил просто перенос, иишка посоветовала добавить второй и чуток маркдауна:)
    full_text = '# '+ art_title + '\n\n' + clean_parsed_text(full_text)

    chars_count = len(full_text) - 4 # поправка на хэш и 2 перевода строки, см. выше :) Кст: переводы строки СЧИТАЮТСЯ эа символы, поэтому не совсем точное тут...
    words_count = len(full_text.split()) - 1  # аналогично.

    # ------- РАЗБИРАЕМ КАРТИНКИ ------- #

    images_count = None
    images_json = None
    all_pics_html = full_article.find_all('figure', class_="sb-image")
    url_pics = []
    if all_pics_html:
        for pic in all_pics_html:
            if pic.find('img'):
                a_pic_url = pic.find('img').get('src')
                # нам нужны только картинки для статьи, всякая реклама - не нужна.
                # пока "статейные" Pics начинались только так: photobooth.cdn.sports.ru/ подобное и ищем
                url_matching = re.search(r"/([\w.-]+)/", a_pic_url)
                            # dumpster? но не реклама - "https://dumpster.cdn.sports.ru/3/17/3751884fa9230088d72e7c5b5a719.jpg?wу=webp&q=90&s=2x&w=730"
                            # dumpster, реклама 'https://dumpster.cdn.sports.ru/0/4a/c13d826d04dd1732c822773878fa1.png?q=90'
                # есть норм. картинки и в dumpster. на основе нескольких десятков примеров видим, что все не рекламные имеют доп. параметры, кроме q=90
                # будем искать только вхождение w=
                url_matching_w = re.search(r"([?&]w=)", a_pic_url)
                if url_matching:
                    if ('photobooth' in url_matching.group(1)) or url_matching_w:
                        url_pics.append(a_pic_url)
                    else:
                        print('WARNING: Урл кажется рекламной картинкой, не добавляем:', a_pic_url)
            else:
                print(f'ВАЖНО: не найден тэг img там, где предполагается картинка! Проверьте тэг figure в тексте статьи (class_="post-body") на странице {art_url}')
                continue
        # количество картинок, может пригодиться для ML-фичи, и для стат интересно
        images_count = len(url_pics)
        # переводим список в JSON-строку для базы
        images_json = json.dumps(url_pics, ensure_ascii=False)
    else:
        # оставил просто чтобы помнить, что отсутствие картинок - это нормально :) 
        #    мы не поймаем момент, когда хтмл-класс для картинок поменяли, если не смотрим глазами статью и результат...
        # print('ВАЖНО: при парсинге не найдены картинки...)
        pass
        
    # ------- РАЗБИРАЕМ ТЭГИ ------- #

    tags_list = []
    # все тэги на конкр. странице
    all_tags = bs_tree.find('div', class_ = 'tags-list')

    if not all_tags:
        print(f'ЭТОНОРМ: Новостных тэгов на странице с id={art_url} не нашлось...')
    else:
        for tag in all_tags.find_all('div', class_="tags-list-item"):
            one_tag = tag.find('a')
            # а вдруг тэг есть, но ссылкой не обзавёлся? предусмотрим!
            if one_tag:
                tag_name = one_tag.find('span')
                tag_img = one_tag.find('img')
                tag_dict = {
                    'tag_name': tag_name.text if tag_name else None,
                    'tag_url': one_tag.get('href'),
                    'tag_img': tag_img.get('src') if tag_img else None,
                }
                tags_list.append(tag_dict)
            else:
                print(f'У новостного тэга на странице {art_url} нет гиперссылки')
        # Это апдейт - сразу переводим в json, чтобы беспроблемно закинуть в БД
        tags_list = json.dumps(tags_list, ensure_ascii=False)
    return (full_text, chars_count, words_count, tags_list, images_count, images_json)

# ----- вспомогательный генератор батчей -----

def generating_batches(lst: list, n_batches: int = 20):
    '''
    разбиваем входящий список на n_batches кусков (по дефолту, 20)
    выдаём назад в режиме генератора
    '''
    for i in range(0, len(lst), n_batches):
        yield lst[i : i+n_batches]


# ----- Функция для забирания урлов и отправления их в парсер -----

def urls_pages_batch_processing(urls_for_fetching:list, pref_batch=20)-> list:
    '''
    В простом цикле перебираем урлы новостей, коннектимся к каждому и спарсиваем полный текст + тэги
    start_url: для универсальности. сейчас парсер заточен на спортс, но можно прокидывать этот урл в парсер и менять тэги\классы под чемпионат.ком, например
    pref_batch: предпочтительный (потому что выборка м.б. меньше батча в реале) размер батча.

    на вход принимаем _список тьюплов_ id-url типа [(3485772, 'https://www.sports.ru/football/blogs/3485772.html') ...]
    на выходе: список тьюплов с распарсенными данными:
        article_id, полный текст статьи, сколько букофф?, сколько слов?, тэги - дикт, сколько картинок?, урлы картинок - список
    '''

    all_full_articles = []
    dead_links = []     # будем сохранять недоступные урлы как (урл, респонс) - чтобы не держать их в базе брифов вечно
    # счётчики. особо не нужны, но пусть остаются
    articles_parsed = 0
    missed_articles = 0
    missed_pages = 0
    pages_downloaded = 0
    total_batches_num = 1 + len(urls_for_fetching) // pref_batch

    print('='*27, 'Запускаем парсер...', '='*27)

    start_time_get = time.perf_counter()

    with requests.Session() as session:
        session.headers.update(headers)

    # в этот раз забабахали собств. генератор, так проще будет разбивать на батчи :)
    for b_count, batched_ids in enumerate(generating_batches(urls_for_fetching, pref_batch)):
        # весь enumerate нужен только чтобы не сидеть паузу после самого посл. батча (и не вводить доп проверки и переменные, чтобы это побороть, как в прошлом скрипте я делал)
        if b_count > 0:         # блок врубается со второго батча
            # между батчами отдыхаем дольше
            delay = random.uniform(10, 20)
            time.sleep(delay)

        for url in batched_ids:
            try:
                response = session.get(url[1], timeout=7)
                if response.status_code == 200:
                    pages_downloaded += 1
                else:
                    print(f"БЫВАЕТ: Не смогли зайти на страницу: {url[1]}, статус: {response.status_code}")
                    missed_pages += 1
                    dead_links.append((url[1], response.status_code))
                    # немного подождём в таким случае, прежде чем продолжать...
                    delay = random.uniform(11, 15)
                    time.sleep(delay)
                    continue

                tree = BeautifulSoup(response.content, 'html.parser')
                one_full_article = parse_fullarticle_page(tree, url[1])
                # если новость (1-й элемент возврата) не нашли на этой странице, скипаем (например, статья с расписанием или ТЭГИ\КЛАССЫ изменили)
                if not one_full_article:
                    print(f'ВАЖНО: Не нашли статьи на странице {url[1]}')
                    missed_articles += 1
                    continue
                # пробрасываем id статьи далее по пайплайну, будет оченно нужен!
                one_full_article = (url[0], *one_full_article)
                all_full_articles.append(one_full_article)
                articles_parsed += 1

            except requests.exceptions.RequestException as e:
                print(f"Ошибка при запросе по адресу {url[1]}: {e}")
                missed_pages += 1 
                missed_articles += 1 # потому что флаг, что всё ОК, ориентируется на мисст артиклс, и странно, что при отсутствии коннекта он рапортует, что скрипт побегал нормально :)
                continue

            # рандомная пауза между урлами в батче
            delay = random.uniform(5, 8)
            time.sleep(delay)

        # небольшой лог после батча, чтобы было видно, что работаем...
        print(f'Обработано урлов: {len(batched_ids)}, батч № {b_count+1} из {total_batches_num}')

    end_time_get = time.perf_counter()
    duration_get = end_time_get - start_time_get
    print('-'*30)
    print(f'''Парсинг занял {duration_get:.0f} сек.
Страниц открыто: {pages_downloaded}, страниц не удалось открыть: {missed_pages},
    обработано статей: {articles_parsed}, не найдено статей на страницах: {missed_articles}''')
    print('='*75)

    return all_full_articles, dead_links, missed_articles


def main(articles_to_fetch=ARTICLES_TO_FETCH, db_choice=DB_CHOICE):

    # так удобнее рулить запуском "извне" - можно ПЕРЕОПРЕДЕЛЯТЬ бд для работы
    global DB_CHOICE, DB_PARAMS
    DB_CHOICE = db_choice  # возможность запустить парс в ДРУГУЮ БД
    print('База данных, псевдоним:', DB_CHOICE)
    DB_PARAMS = config.get_db_params(DB_CHOICE)

    # забираем последние N необработанных брифов
    articles_to_parse = get_last_n_urls(DB_PARAMS, TABLE_NAME_ARTICLES, articles_to_fetch)
    if len(articles_to_parse) < 1:
        print('Обрабатывать нечего! Отдыхаем.')
        return '', 0, True    # статьи, кол-во мёртвых ссылок, всё ли было Ок

    is_parse_or_db_ok = True

    # ...отправляем их в ПАРСЕР
    arts, dlinks, missed_articles = urls_pages_batch_processing(articles_to_parse)
    if missed_articles > 0:
        is_parse_or_db_ok = False

    start_time_get = time.perf_counter()
    # если парсеру встретились недоступные урлы, будем заносить...
    if len(dlinks) > 0:
        print('Обновляем данные по недоступным статьям...')
        updating_failed_links(dlinks, db_params=DB_PARAMS, table_name=TABLE_NAME_FAILED_LINKS)

    if len(arts) > 0:
        # ...потыренное надо схоронить!
        inserted_art_ids = SavingFullArticles_DB(arts, DB_PARAMS, TABLE_NAME_FULL_ARTICLES)

        # не в облака, так в личные закрома...
        # если на выходе имеем не список - значит только что сработало исключение и ничего не вышло
        if isinstance(inserted_art_ids, list):
            print('☑ Всё прошло успешно. Самый свежий вставленный id:', max(inserted_art_ids, default=-1))
            print(f'Работа с базой данных заняла {(time.perf_counter() - start_time_get):.1f} сек.')
        else:
            print('ВАЖНО: Сохранение в БД не получилось, пытаемся сохранить в JSON...')
            SavingFullArticles_JSON(arts)
            is_parse_or_db_ok = False

    update_launches_table(
        DB_PARAMS, TABLE_NAME_LAUNCHES, 'fetching_full_articles', 
        is_parse_or_db_ok, articles_to_fetch
    )

    return arts, dlinks, is_parse_or_db_ok


if __name__ == '__main__':
    svd_data, dd_links, success = main(articles_to_fetch=10, db_choice='all')

'''
FIXED: 2.12 МДЕ. НАТОЛКНУЛСЯ ЕЩЁ НА ЗАГВОЗДКУ. ТЭГИ! АЙДИ ТЭГАМ МЫ НАЗНАЧАЕМ САМИ... И ИХ НАДО ПОДТЯНУТЬ тоже в НОВУЮ БД...,
иначе айди будут не совпадать... Хорошо хоть толком эти айди в коде и в бд почти не юзаются, много править не нужно... (кст ЛОЛ это ещё один КОСЯК, я по-прежнему записываю поле Тэгс как джсон, а потом его разбираю, вместо того, чтобы писать туда айдишники тэгов (как с авторами!) лол)
ПОКА: ОЧИСТИТЬ ТАБЛУ С ТЭГАМИ В НОВОЙ БД, ДОБАВИТЬ Ф-ИЮ В ТАБЛИЧКО-СТРОЕНИЕ...

есть статьи просто из одной картинки: https://www.sports.ru/football/blogs/3567326.html
парсер на них ругается, но продолжает "КРИТИЧНО: параграфов полной статьи не обнаружно на странице https://www.sports.ru/football/blogs/3567326.html, выходим"
Выходить тут, конечно, НЕ НУЖНО. поправлю текст

30.11 1. НАЧАТЬ ЗАПОЛНЯТЬ КОНФИГ, РАЗОБРАТЬСЯ, КАКИЕ КОНСТАНТЫ ГДЕ ХРАНИТЬ И КАК ЗАБИРАТЬ
    2. В ФЕТЧЕ БРИФОВ: ВВЕСТИ КОНСТАНТУ ЗАДЕРЖКИ В 1 ДЕНЬ ПРИ ПАРСИНГЕ ВСЕХ СТАТЕЙ. ТАКЖЕ СДЕЛАТЬ КОНСТАНТУ РЕЖИМА - ВСЕ СТАТЬИ ИЛИ ПОПУЛЯРНЫЕ! В ЗАВИСИМОСТИ ОТ ЭТОГО ПЕРЕКЛЮЧАТЬ ФИЛЬТР В БРИФАХ...
    3. РАЗОБРАТЬСЯ, ПОЧЕМУ ПУСТО В АРТИКЛ-ТЭГЗ-МАППИНГ! ВИДИМО, ДЕЛАЛ 1 РАЗ КАКИМ-ТО СКРИПТОМ...
    
22.11 УЖЕ НЕСКОЛЬКО РАЗ НЕТ КОННЕКТА К ОДНОЙ НОВОСТИ, ВИДИМО УДОЛИЛИ

Надо сделать штуку, чтобы не лезть в такое постоянно.
После каждого прогона - добавляем проблемные урлы в отд. таблицу и записываем туда счётчик, и + 1, если там урлы такие есть

И если счётчик превысил цифру 5 - "вычёркиваем" его из таблицы брифов, в поле full text можно записать чтонить вроде
"недоступная статья по результатам N проверок" (главное чтобы не NULL, чтобы айди не подхватывался для проверки в след. заход).
апд. А, не, у меня там флаг... WHERE has_full_text = FALSE

То есть надо наверное добавить ещё поле типа deleted или inaccessible, и собирать статьи на фуллтекст_парс с условие WHERE has_full_text = FALSE AND deleted = FALSE
'''

'''
26.11 FIXED:

Подключаемся к таблице articles_briefs, чтобы забрать 20 записей без полного текста...
☑ Успешно получено записей: 0
Обрабатывать нечего! Отдыхаем.
'''

# %% [code] {"execution":{"iopub.status.busy":"2026-12-03T04:36:46.341502Z","iopub.execute_input":"2026-12-03T04:36:46.342518Z","iopub.status.idle":"2026-12-03T04:36:46.348143Z","shell.execute_reply.started":"2026-12-03T04:36:46.342481Z","shell.execute_reply":"2026-12-03T04:36:46.347164Z"}}
# svd_data
# dd_links
# success

# %% [code]
