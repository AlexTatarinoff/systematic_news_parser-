# %% [code] {"jupyter":{"outputs_hidden":false},"execution":{"iopub.status.busy":"2026-12-30T21:40:54.496281Z","iopub.execute_input":"2026-12-30T21:40:54.496572Z","iopub.status.idle":"2026-12-30T21:40:54.502174Z","shell.execute_reply.started":"2026-12-30T21:40:54.496539Z","shell.execute_reply":"2026-12-30T21:40:54.501050Z"}}
# 4.12 для режима "парсить до даты" - проверка на корр. даты
# ПЕРВЫМ ДЕЛОМ ПРОПИСАТЬ СИНХРОН ДЛЯ НОВЫХ КАНАЛОВ!!!1
#  здесь будет попроще - просто вызвать update_channels_table с другими дб_парамс...

# 2.12 10:30 И тут же DONE )) синхронизаиия айди каналов в БД, если у нас их две...

# %% [markdown]
# ## DONE. РАЗОБРАТЬСЯ! 14.12
# 
# спарсили 19000 брифов, и вот-те на...
# 
# ==================== Данные по статьям и блогам успешно выбраны ====================
# 
# 10144.7s	27	Успешное подключение к БД для записи брифов статей в таблицу articles_briefs
# 
# 10149.6s	28	Произошла ошибка: value too long for type character varying(255)
# 
# 10149.6s	29	.
# 10149.6s	30	 Подробнее:
# 
# 10149.6s	31	Traceback (most recent call last):
# 
# 10149.6s	32	  File "/tmp/ipykernel_17/870567131.py", line 282, in SavingBriefsArt_DB
# 
# 10149.6s	33	    inserted_rows = execute_values(cursor, query, fetched_briefs, fetch=True)
# 10149.6s	34	  File "/usr/local/lib/python3.13/dist-packages/psycopg2/extras.py", line 1299, in execute_values
# 10149.6s	35	    cur.execute(b''.join(parts))
# 10149.6s	36	    ~~~~~~~~~~~^^^^^^^^^^^^^^^^^
# 
# 10149.6s	37	psycopg2.errors.StringDataRightTruncation: value too long for type character varying(255)

# %% [code] {"jupyter":{"outputs_hidden":false},"execution":{"iopub.status.busy":"2026-12-30T21:40:54.503589Z","iopub.execute_input":"2026-12-30T21:40:54.503859Z","iopub.status.idle":"2026-12-30T21:40:54.520707Z","shell.execute_reply.started":"2026-12-30T21:40:54.503829Z","shell.execute_reply":"2026-12-30T21:40:54.519646Z"}}
# Скрипт для забирания кратких данных ("брифов") статей

# %% [code] {"jupyter":{"outputs_hidden":false},"execution":{"iopub.status.busy":"2026-12-30T21:40:54.769683Z","iopub.execute_input":"2026-12-30T21:40:54.770450Z","iopub.status.idle":"2026-12-30T21:41:16.847630Z","shell.execute_reply.started":"2026-12-30T21:40:54.770410Z","shell.execute_reply":"2026-12-30T21:41:16.846938Z"}}
import json
import math
import re
import random
import requests
import sys
import time
import traceback

import pandas as pd
import numpy as np
import psycopg2

from datetime import datetime, date, timezone, timedelta
from psycopg2.extras import execute_values

import config
import db_functions as dbf
# это тоже наши доп. функции
from utils import timestamp_transforming

# конфиг + секретики .env, но крутим всё по-прежнему в кэгл)

# тут фактически - выбор БД
DB_CHOICE = config.CURRENT_DB_ALIAS  # 'popular' или "all"
DB_PARAMS = config.get_db_params(DB_CHOICE)

#|%%%%%%%%%%%%%%%%%%%%%%%%| ПАРАМЕТРЫ БД |%%%%%%%%%%%%%%%%%%%%%%%%|

# лень бегать по всему скрипту исправлять все вхождения... кэгл ацко неудобен в этом плане
TABLE_NAME_ARTICLES = config.TABLE_NAME_ARTICLES
TABLE_NAME_BLOGS = config.TABLE_NAME_BLOGS
TABLE_NAME_AUTHORS = config.TABLE_NAME_AUTHORS
TABLE_NAME_CHANNELS = config.TABLE_NAME_CHANNELS
TABLE_NAME_LAUNCHES = config.TABLE_NAME_LAUNCHES

# |%%%%%%%%%%%%%%%%%%%%%% ПАРАМЕТРЫ ПАРСЕРА %%%%%%%%%%%%%%%%%%%%%%|

TIMESHIFT = config.BriefsParser.TIMESHIFT  # сдвиг стартовой точки парсера, по дефолту 24 часа
ARGS_ALL_ARTICLES = config.get_parser_args(DB_CHOICE, TIMESHIFT)
QUERY_BASE_URL = config.BriefsParser.QUERY_BASE_URL
headers = config.BriefsParser.headers

# |%%%%%%%%%%%%%%%%%% РЕЖИМ ПАРСИНГА ПО УМОЛЧАНИЮ %%%%%%%%%%%%%%%%%%%|

# случай, когда мы запускаем парсер на пустой новёхонькой базе.
# пока влияет только на то, будут ли соответствия id - название канала НОВЫЕ, а не прописанные в моём json'e
FRESH_START = config.FRESH_START   # == False

PARSE_MODE = config.BriefsParser.PARSE_MODE
PARSE_MODE = 'n_last_articles'
# для режима "парсить до определённой даты" мы юзаем ту же переменную last_saved_ts, в которую кладём таймстемп даты из PARSE_UNTIL
PARSE_UNTIL = config.BriefsParser.PARSE_UNTIL

# для режима "скачать последние N статей" ('n_last_articles') нужно вручную задать след. константу
# не забываем, что реальное кол-во забранных статей будет кратно десяти: задали 3 - получили 10, задали 11 - держите 20
ARTICLES_TO_FETCH = config.BriefsParser.ARTICLES_TO_FETCH
ALL_ARTICLES_FILTER = config.ALL_ARTICLES_FILTER


# =-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=- #
#   -----------------  П А Р С Е Р  --------------------   #
# =-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=- #


# ВТОРОЙ ПОЛНОТЕКСТ-ПАРСЕР: для блогов. "Бесконечная" лента, изначально подгружается 10 статей.
# КСТАТИ тоже ВАЖНЫЙ МОМЕНТ! Таймстемпы из джсона - они по нулю UTC, то есть на 3 часа меньше реальной даты публикации

def EndlessFeedDownloading(n_articles=10, last_saved_ts=None) -> list:
    '''
    n_articles - сколько брифов мы хотим собрать
    last_saved_ts - дата-время, до которого будем собирать статьи (задействовано в двух режимах запуска парсера)
    '''

    all_articles = []
    iteration = 0
    # в одной "порции" бесконечной ленты блогостатей - 10 айтемов
    #  => для "не круглых" значений articles_to_fetch реально забранное кол-во статей будет кратно 10

    print(f'{"="*15} Запускаем парсер для сбора брифов статей из блогов {"="*15}')
    print(f'Режим парсинга: {PARSE_MODE}')
    print('Отправляем GET-параметры через базовый урл для сбора брифов статей из блогов')
    # Открываем ОДНУ сессию на все запросы
    with requests.Session() as session:
        session.headers.update(headers)
        # были ли проблемы с подгружением статей?
        is_connection_ok = True
        # кол-во попыток коннекта
        attempts = 0
            # скрытый рычаг, чтобы подтягивать данные старше какого-либо периода, т.к. режима парсить "вглубь от" нет
        # ARGS_ALL_ARTICLES['feeding']['last_published'] = timestamp_transforming(date_string='10.10.2026 23:59:00')

        # переписал с цикла for - так просто удобнее реализовать разные режимы скрейпинга (посл. N статей, до посл. сохранённого и т.п...)
        # крч чтоб помнить: одна итерация цикла - ОДНА ПОРЦИЯ подгружаемых статей, это 10 штук
        while True:
            # аххах, из-за того, что объявляю урл вне цикла что происходит? правильно, в каждой итерации мы скачиваем одни и те же первые брифы...
            # fixed
            url = QUERY_BASE_URL + json.dumps(ARGS_ALL_ARTICLES)
            try:
                # делаем запрос ЧЕРЕЗ СЕССИЮ, она использует уже открытое соединение
                response = session.get(url, timeout=7)

                if response.status_code != 200:
                    print(f"Ошибка запроса: {response.status_code}")
                    is_connection_ok = False
                    attempts += 1
                    if attempts > 3:
                        print('ВАЖНО: проблемы со связью, не удалось подключиться больше 3 раз')
                        break
                    else:
                        time.sleep(random.uniform(7, 10))
                        continue

                # на этот раз всё просто - у нас в ответе чистейшей воды джейсончик без всякой хтмльщины!
                data = response.json()
                posts = data.get('documents')
                if not posts:
                    print("Статьи не удалось подгрузить...")
                    is_connection_ok = False
                    continue

                all_articles.extend(posts)

                # несколько условий по выходу... здесь цикл while очень помогает в условиях, когда мы явно не прокидываем в процедуру PARSE_MODE
                if len(all_articles) >= n_articles and not last_saved_ts:
                    print(f'\nНабрали нужное кол-во статей ({len(all_articles)}), выходим...')
                    break

                # условие значит, что мы "перескочили" через посл. сохранённую статью
                if last_saved_ts and last_saved_ts > data.get('last_published'):
                    print('\nБолее "старые" статьи у нас уже есть, выходим...')
                    break

                if not data.get('has_more_documents'):
                    print('\nСтатей больше нет, спарсили буквально всё! Выходим...')
                    break

                # вывод, чтобы было видно, что мы не зависли :)
                if iteration == 0:
                    print('Всего загружено статей: ', end='')
                else:
                    print(len(all_articles), end='... ')

                # если скрипт запускается даже раз в неделю, это условие не должно выполняться, но для цикла while стоп необходим...
                if iteration > 2000:
                    print('ВАЖНО: Достигли макс. значения глубины парсинга за один запуск: 2000 порции брифов (2000x10 статей).')
                    break

                ARGS_ALL_ARTICLES['feeding']['last_published'] = data.get('last_published')

            except requests.exceptions.RequestException as e:
                print(f"\nСетевая ошибка: {e}")

            iteration += 1
            time.sleep(random.uniform(4, 7))

    return all_articles, is_connection_ok


def picking_briefs_data(all_articles):
    # --- ЦИКЛ ПЕРВИЧНОЙ ОБРАБОТКИ СТАТЕЙ ---
    # (ДАННЫЕ ДЛЯ БД, ПО ЭТИМ ДАННЫМ ОТДЕЛЬНЫМ СКРИПТОМ БУДЕМ ЗАБИРАТЬ ПОЛНЫЕ СТАТЬИ - СХЕМА, КАК С НОВОСТНЫМ ХАБОМ... )
    articles_data_to_save = []
    blogs_data_to_save = []
    authors_data_to_save = set() # тут просто айди-имя для авторов
    unique_blog_id  = set() # простой способ скипнуть повторы блог-Id...
    if all_articles:
        try:
            for post in all_articles:
                # for aut in post.get('authors', []):
                #     author_id = aut['id']
                    
                #     if author_id not in [1117486577, 1117472477]:
                #         continue
                #     else:
                #         print(author_id)
                    
                # простейший фильтр от ии-спама и всяких ставок, кол-во лайков больше заданного (1 на момент парсинга 30.11)
                # также напомню: мы НЕ берём голоса в базу на этом этапе! в бд их вообще нет, мы забираем голоса только на этапе Анализа... это даёт точную картину в моменте 
                article_rating = post.get('rating')
                if article_rating:
                    article_likes = article_rating.get('plus')
                    if article_likes is not None:
                        if int(article_likes) < ALL_ARTICLES_FILTER.likes:
                            continue    # cutted by filter, continu...
                    else:
                        print(f'ВАЖНО: нашли дикт rating, но его значение plus куда-то пропало... Проверьте бриф:\n{post}')                  
                else:
                    print(f'ВАЖНО: Не удалось считать рейтинг брифа, проверьте дикт rating в считанном post. Бриф не будет скипнут, если всё остальное в порядке... \Бриф:\n{post}')

                article_title = post.get('title')
                article_url = post.get('desktop_url')
                article_id = post.get('id')
                article_date = post.get('ptime').get('full')  # у спортса есть 'ptime' - когда впервые статья опубл., и есть 'published' - когда снова статью вывесили на главную
                blog_id = post.get('blog').get('id')
                blog_slug = post.get('blog').get('webname')
                blog_url = post.get('blog').get('url')
                blog_name = post.get('blog').get('name')
                authors_ids = []
                for aut in post.get('authors', []):
                    author_id = aut['id']
                    if author_id:
                        authors_ids.append(author_id)
                        authors_data_to_save.add(tuple([author_id, aut.get('nick')]))
                channel_id = dbf.get_channel_id_by_name(article_url)

                # сразу формируем список из тьюплов, проще вносить в нашу БД

            # -------------- ФОРМИРУЕМ ДАННЫЕ ДЛЯ ВСТАВКИ В ТАБЛ. БРИФОВ СТАТЕЙ ---------------
                articles_data_to_save.append(
                    (channel_id, article_title, article_url, blog_id, json.dumps(authors_ids), article_date, article_id)
                    )
            # -------------- ФОРМИРУЕМ ДАННЫЕ ДЛЯ ВСТАВКИ В ТАБЛ. БЛОГОВ ---------------
                # добавляем только если есть чо
                if blog_id:
                    blogs_data_to_save.append(
                        (blog_slug, blog_id, blog_url, blog_name)
                        )


            print(f'{"="*20} Данные по статьям и блогам успешно выбраны {"="*20}')
        except Exception as e:
            print('\n! Вероятно, не удалось собрать данные из json, проверьте ключи title, desktop_url, id, authors (+вложенные id для авторов)')
            err_text = traceback.format_exc()   # полная трассировка как текст
            print(f"Ошибка: {e}\nПодробнее:\n{err_text}")
    else:
        print('ВАЖНО: Список статей пуст, выходим')

    return (articles_data_to_save, blogs_data_to_save, authors_data_to_save)


def main(
    parse_mode = PARSE_MODE, parse_until = PARSE_UNTIL,
    articles_to_fetch = ARTICLES_TO_FETCH, db_choice = DB_CHOICE
):
    '''
    Режимы работы скрипта: 'till_last_saved', 'n_last_articles', 'till_certain_date'
    ---
    till_last_saved
    до последнего сохранённого брифа
    ---
    till_certain_date
    parse_until
    для режима "парсить до определённой даты" мы юзаем ту же переменную last_saved_ts, в которую кладём таймстемп даты из PARSE_UNTIL
    пример parse_until = '2026-10-15 00:00'
    ---
    n_last_articles
    для режима "скачать последние N статей" нужно вручную задать articles_to_fetch
    не забываем, что реальное кол-во забранных статей будет кратно десяти: задали 3 - получили 10, задали 11 - держите 20
    '''

    # наш скрипт теперь запускается извне - поэтому либо так, либо прокидывать эти "константы" во все соотв. функции...
    global PARSE_MODE, PARSE_UNTIL, ARTICLES_TO_FETCH
    PARSE_MODE = parse_mode
    PARSE_UNTIL = parse_until
    ARTICLES_TO_FETCH = articles_to_fetch

    # дублировал из старта в main, чтобы удобнее рулить запуском "извне" - здесь могут ПЕРЕОПРЕДЕЛЯТЬ бд для работы
    global DB_CHOICE, DB_PARAMS, TIMESHIFT, ARGS_ALL_ARTICLES
    DB_CHOICE = db_choice  # вот оно - возможность запустить парс в ДРУГУЮ БД (на тек. момент другая - это все статьи)
    print('База данных, псевдоним:', DB_CHOICE)
    DB_PARAMS = config.get_db_params(DB_CHOICE)
    ARGS_ALL_ARTICLES = config.get_parser_args(db_choice, TIMESHIFT)

    # режим работы влияет на то, какую дату будем брать как последнюю сохранённую
    if parse_mode == 'till_last_saved':
        last_saved_ts = dbf.get_last_saved_date(DB_PARAMS, TABLE_NAME_ARTICLES)
        if not last_saved_ts:
            print('Не удалось получить дату последнего сохранённого брифа. Переключаем режим в n_last_article')
            PARSE_MODE = 'n_last_articles'
    elif parse_mode == 'till_certain_date':
        try:
            last_saved_ts = int(datetime.strptime(parse_until, "%Y-%m-%d %H:%M").timestamp())
        except Exception as e:
            print(f"Переданная дата {parse_until} для режима 'парсинга до даты' не соответствует формату ГГ-ММ-ДД чч:мм. Выходим...")
            sys.exit            
    elif parse_mode == 'n_last_articles':
        last_saved_ts = None
    else:
        print(f'Неизвестный режим парсера: {parse_mode}, выходим из скрипта...')
        sys.exit()
    

    # v.22ноября - забираем каналы ИЗ БД и перекидываем их в глобальный дикт для удобства
    global CHANNELS
    CHANNELS = dbf.get_channels_from_db(DB_PARAMS, TABLE_NAME_CHANNELS)
    # 31.12 таким способом прокидываем каналы в скрипт с функциями для БД
    dbf.init_channels(CHANNELS)

    # --- ПОГНАЛИ ПАРСИТЬ ---
    # в connect_success пока не делаем различий между проблемами коннекта и парсинга
    arts, connect_success = EndlessFeedDownloading(articles_to_fetch, last_saved_ts)
    
    # если не набрали статей, сразу выходим
    if len(arts) == 0:
        print('ВАЖНО: Cтатьи получить не удалось, выходим.')
        dbf.update_launches_table(
            DB_PARAMS, TABLE_NAME_LAUNCHES, 'fetching_article_briefs', 
            connect_success, articles_to_fetch
        )    
        return arts, connect_success
    else:
        data_to_save = picking_briefs_data(arts)
        # articles_data_to_save
        dbf.saving_briefs_art_db(data_to_save[0], DB_PARAMS, TABLE_NAME_ARTICLES)
        # blogs_data_to_save
        dbf.saving_blogs_data_db(data_to_save[1], DB_PARAMS, TABLE_NAME_BLOGS)
        # authors_data_to_save, БД спокойно кушает множества при вставке, можно не отправлять списком
        dbf.saving_authors_data_db(data_to_save[2], DB_PARAMS, TABLE_NAME_AUTHORS)
        dbf.update_launches_table(
            DB_PARAMS, TABLE_NAME_LAUNCHES, 'fetching_article_briefs', 
            connect_success, articles_to_fetch
        )  
    return data_to_save, connect_success


if __name__ == '__main__':
    saved_data, is_success = main(parse_mode='n_last_articles', 
                                  articles_to_fetch=160, db_choice='all') # popular - запускается по дефолту, если отдельно скрипт стартовать!

# %% [code] {"execution":{"iopub.status.busy":"2026-12-30T21:41:16.849034Z","iopub.execute_input":"2026-12-30T21:41:16.849393Z","iopub.status.idle":"2026-12-30T21:41:16.853176Z","shell.execute_reply.started":"2026-12-30T21:41:16.849372Z","shell.execute_reply":"2026-12-30T21:41:16.852207Z"}}
# is_success

# %% [code]


# %% [markdown]
# Та самая ошибка с превышением длины поля...
# 
# 
# 10144.7s	27	Успешное подключение к БД для записи брифов статей в таблицу articles_briefs
# 
# 10149.6s	28	Произошла ошибка: value too long for type character varying(255)
# 
# 10149.6s	29	.
# 10149.6s	30	 Подробнее:
# 
# 10149.6s	31	Traceback (most recent call last):
# 
# 10149.6s	32	  File "/tmp/ipykernel_17/870567131.py", line 282, in SavingBriefsArt_DB
# 
# 10149.6s	33	    inserted_rows = execute_values(cursor, query, fetched_briefs, fetch=True)
# 10149.6s	34	  File "/usr/local/lib/python3.13/dist-packages/psycopg2/extras.py", line 1299, in execute_values
# 10149.6s	35	    cur.execute(b''.join(parts))
# 10149.6s	36	    ~~~~~~~~~~~^^^^^^^^^^^^^^^^^
# 
# 10149.6s	37	psycopg2.errors.StringDataRightTruncation: value too long for type character varying(255)

# %% [markdown]
# 15.12 3:28 Начинаю расследование!
# 
# Вчера спарсил 19000 брифов - а это месяца три, думал забрал с апреля по почти начало года... но на этапе вставки всё отвалилось! Причина - недоинжиниринг табличек в БД... дауж. В дальнейшем хорошо бы имплементировать запись в БД напарсенной инфы через каждые например 1000 айтемов - чтобы вот так впустую 8 часов работы не пропадали
# 
# Что же там вылезло за пределы 255? проверяю в БД размеры, скорее всего это тайтл - название статьи
# 
# есть также
# - название тэга tag_name
# - урл блога blog_url 
# 
# Что-то из этих трёх...
# 
# 

# %% [markdown]
# #### 7:27ам Барабанная дробь...
# 
# ступил, заново запустил парсер на 500 статей, хотя сохранёнка-то у меня уже была, мог сразу же найти виновника... ну да ладно. А так сделал несколко заходов, сначала по 1000-2000, а потом по 500, и вот в начале мартовских данных отыскал виновника.
# 
# иии... это конечно был заголовк)
# 
# for cnt, title in enumerate(dat[1]):
#     if len(title)>254:
#         print(title, '\nДлина заголовка:', len(title))
#         display(dat.iloc[cnt])
# 
# 
# Внезапный совет, который Криштиану Роналду дал Войчеху Шченсны: «Мой друг, который сейчас играет в Саудовской Аравии, однажды сказал мне, что важно оставаться в футболе как можно больше, чтобы заработать достаточно, чтобы не оказаться на телевидении после выхода на пенсию» 
# 
# --->>>  **Длина заголовка: 273**  <<<-----
# 
# 0                                                    1
# 1    Внезапный совет, который Криштиану Роналду дал...
# 2    https://www.sports.ru/football/blogs/3127743.html
# 3                                              91876.0
# 4                                         [1033865018]
# 5                                  2023-04-03 18:30:58
# 6                                              3127743
# 
# 
# 273 символа! моя табличка в БД такого не знает ))
# ну что ж, век живи - век учись )
# 
# Поставлю-ка var на 512 символов - уж больше-то некуда, правда ведь, Спортс? :)
# 
# 
# 8:50 всё пофиксил, запускаю заново парс брифов!

# %% [markdown]
# DONE 8:50.  15.12 ПЕРЕДЕЛАТЬ ПОЛЕ ТАЙТЛ ИЗ 255 В 512 ПО СИМВОЛАМ
# 
# В ТАБЛИЧКЕ ДЛЯ БРИФОВ
# 
# Исправлено простым запросом
# 
# query= f'ALTER TABLE {TABLE_NAME_ARTICLES} ALTER COLUMN title TYPE VARCHAR(512);'

# %% [code]
