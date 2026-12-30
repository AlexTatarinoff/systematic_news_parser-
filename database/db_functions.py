# 29.11 начинаем потихоньку перетаскивать функции для работы с БД в отдельный файл для порядка...

import re
import psycopg2

from datetime import datetime, date, timezone, timedelta
from psycopg2.extras import execute_values

import config
TB_CHANNELS = config.TABLE_NAME_CHANNELS
TB_ARTICLE_BRIEFS = config.TABLE_NAME_ARTICLES
TB_ARTICLE_CONTENT = config.TABLE_NAME_FULL_ARTICLES

UTC_ZONE = config.MSK

CHANNELS: dict = {}

# =-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-= #
#   ------------  D B   F U N C T I O N S  --------------   #
# =-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-=-= #


# <><><><><><><><><><><><><><><><>
# ---   UTILS: общие функции   ---
# <><><><><><><><><><><><><><><><>

def update_launches_table(db_params, table_name, script_name, was_it_ok, items_num):
    '''
    Обновляем данные по запуску скрипта script_name
    - was_it_ok - успешно ли всё прошло (в начальной версии всё в одну кучу - и коннект, и траблы с парсингом, не важно)
    - items_num - сколько брифов\статей парсили
    '''
    try:
        conn = psycopg2.connect(**db_params)
        cursor = conn.cursor()
        query = f"""
            INSERT INTO {table_name} (
                script_name, is_success, items_num
            )
            VALUES %s
        """
        execute_values(cursor, query, ((script_name, was_it_ok, items_num),))
        conn.commit()
    except Exception as e:
        print(f"Произошла ошибка: {e}")
        if conn:
            conn.rollback()
        return False
    finally:
        if 'cursor' in locals(): cursor.close()
        if 'conn' in locals(): conn.close()
            
    return True


# --- выдаём данные из лога запусков отдельных скриптов ---
def get_launch_log(db_params, table, script_name='_all', num_rows=1):
    '''
    Забираем последние num_rows записей из таблички логов запусков 
    для скрипта script_name
    По дефолту выдаём данные для всех скриптов, но ОДНУ строку.
    Если указан скрипт - только дату, успешность и число забираемых статей\новостей
    '''
    try:
        results = None
        conn = psycopg2.connect(**db_params)
        cursor = conn.cursor()
    
        if script_name == '_all':
            query = f"""
            SELECT * FROM {table}
            ORDER BY launch_date DESC
            LIMIT %s
            """
            cursor.execute(query, (num_rows, )) 
        else:
            query = f"""
                SELECT launch_date, is_success, items_num
                FROM {table}
                WHERE script_name = %s
                ORDER BY launch_date DESC
                LIMIT %s
            """           
            cursor.execute(query, (script_name, num_rows))
        
        results = cursor.fetchall()
        conn.commit()        
    except Exception as e:
        print(f"Не удалось получить данные из лога запусков в таблице {table}.\nПроизошла ошибка: {e}")
        if conn:
            conn.rollback()
    finally:
        if 'cursor' in locals(): cursor.close()
        if 'conn' in locals(): conn.close()
            
    return results


# ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
# --   для скрипта по обработке брифов статей   --
# vvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv

# ----- инициализируем глобальный дикт CHANNELS -----
def init_channels(channels):
    '''
    в ооп такой бы фигни не было, ну уж как умеем
    '''
    global CHANNELS
    CHANNELS = channels

# ----- забираем из БД названия каналов для дикта CHANNELS -----

def get_channels_from_db(db_params, table_name):
    '''
    забираем из БД названия каналов, немного трансформируем их (ключи и значения местами меняем)
    возвращаем в том виде, который используется в скрипте
    '''

    all_channels = None

    try:
        conn = psycopg2.connect(**db_params)
        cursor = conn.cursor()

        query = f"SELECT * FROM {table_name}"

        cursor.execute(query)
        channels_data = cursor.fetchall()
        conn.commit()

    except Exception as e:
        print(f"не удалось получить данные по каналам из таблицы {table_name}. Произошла ошибка: {e}")
        if conn:
            conn.rollback()
    finally:
        if 'cursor' in locals(): cursor.close()
        if 'conn' in locals(): conn.close()

    # сразу переводим каналы в такой дикт, какой юзается здесь в скрипте
    try:
        if channels_data and len(channels_data) > 0:
            all_channels = {chan:id for (id, chan) in channels_data}
            print('Успешно считали из БД и сохранили локально инфу о каналах CHANNELS')
        else:
            if not FRESH_START:
                print('КРИТИЧНО: таблица с каналами, вероятно, пустая, без этой информации нельзя продолжать скрипт')
                print('Если вы запустили парсеры с нуля, и хотите набирать собственный маппинг соответствий id->channels, перезапустите скрипт с флагом FRESH_START = True')
                sys.exit()
            else:
                print('Таблица с каналами пустая или не получена, но проставлен флаг FRESH_START = True, поэтому продолжаем')
                all_channels = {}
    except Exception as e:
        print('Возникли какие-то проблемы с данными по каналам из ДБ...')
        if not FRESH_START:
            print('...и поскольку не проставлен режим FRESH_START, продолжать не можем. Выход из скрипта')
            sys.exit()
        else:
            print('...но проставлен флаг FRESH_START = True, поэтому продолжаем')
            all_channels = {}

    return all_channels


# ----- отдаём дату последнего сохр. брифа в виде timestamp -----

def get_last_saved_date(db_params, table_name) -> int:
    '''
    отдаём дату последнего сохр. брифа статьи в виде timestamp (интовый)
    '''
    
    try:
        conn = psycopg2.connect(**db_params)
        cursor = conn.cursor()
        sql_query = f'''
        SELECT published_at FROM {table_name}
        ORDER BY published_at DESC
        LIMIT 1
        '''
        cursor.execute(sql_query)
        raw_data = cursor.fetchall()
    except Exception as e:
        print(f'Не удалось подключиться или выполнить запрос в БД {table_name}. Ошибка {e}')
        return None
    finally:
        if 'cursor' in locals(): cursor.close()
        if 'conn' in locals(): conn.close()

    return int(raw_data[0][0].timestamp()) if raw_data else None # а если там пусто, а ты лезешь по индексу? во-от


# ----- добавлям новое значение в табличку каналов -----

def update_channels_table(db_params, table_name, new_channels):
    '''
    new_channels - лист из тьюплов (айди_канала, имя канала)
    '''
    try:
        conn = psycopg2.connect(**db_params)
        cursor = conn.cursor()
        query = f"""
            INSERT INTO {table_name} (
                channel_id, channel_name
            )
            VALUES %s
            ON CONFLICT (channel_id)
            DO NOTHING
            RETURNING channel_id, channel_name;
        """
        execute_values(cursor, query, new_channels)
        inserted = [row for row in cursor]
        conn.commit()
        print(f"Вставленные новые записи: {inserted}")
    except Exception as e:
        print(f"Произошла ошибка: {e}")
        if conn:
            conn.rollback()
        return False
    finally:
        if 'cursor' in locals(): cursor.close()
        if 'conn' in locals(): conn.close()
            
    return inserted


# ----- выдаём айди канала по названию канала из урла и обновляем список, если канал раньше не встречался -----

def get_channel_id_by_name(url):
    '''
    prev. version comment: "Эта штука нам нужна для того, чтобы вместо темы блога\канала сайта, например, "футбол" записывать числа 1, 2...
    Чот наверное лишние усилия, ну да ладно, сделал и жаль удалять ))
    крч,
    берём урл статьи для блога на спортсе,
    возвращаем число, соотв. виду спорта (сами определяем этот номер в глоб. словаре CHANNELS).
    если канал не нашли в урле -> -1, если не нашли канал среди имеющихся - апдейтим словарь, записываем в файлик"

    Актуальное:
    То же самое, что и пред. версия функции, но "более взрослая" - если у нас уже есть БД,
    логичнее хранить инфу "айди - название канала" ТАМ.

    если канал не нашли в урле -> -1, если не нашли канал среди имеющихся - апдейтим и БД, и локальный словарь глобально
    '''
    
    if "CHANNELS" not in globals():
        raise RuntimeError("Сперва надо вызывать init_channels() с диктом каналов CHANNELS")
        
    # обязательно, будем изменять их туть
    global CHANNELS

    # достаём то, что между слэшами перед словом blogs
    #    пример актуального на 11.10.26 урла: 'https://www.sports.ru/football/blogs/3522667.html'
    id_matching = re.search(r"/([\w-]+)/blogs", url)
    if id_matching:
        sports_name = id_matching.group(1)
    else:
        print('ИСПРАВИТЬ: Структура урла для статей блогов поменялась, не найден вид спорта в урле', url)
        return -1

    channel_id = CHANNELS.get(sports_name)

    if not channel_id:
        print(f'Найден новый канал спорта: {sports_name}. Записываем его в базу данных!')
        #костыль на костыле)) еслиб сразу писал в БД, автоинкремент поля - и все дела ))
        channel_id = max(CHANNELS.values())+1 if CHANNELS.values() else 1  # иначе упадёт при пустой таблице и самом первом добавлении
        try:
            # обновляем таблицу
            upd_res = dbf.update_channels_table(db_params=DB_PARAMS, table_name=TABLE_NAME_CHANNELS, new_channels=[(channel_id, sports_name),])
            # костыль для авто-обновления и табл. каналов в ДРУГОЙ БД, чтобы не расходились...
                # определяем имя бд, в которую НЕ пишем сейчас данные
            opposite_db_alias = [item for item in config.DB_CHOICES.keys() if DB_CHOICE not in item]
            DB_PARAMS_OPPOSITE = config.get_db_params(opposite_db_alias[0])
            upd_res_sync = dbf.update_channels_table(DB_PARAMS_OPPOSITE, TABLE_NAME_CHANNELS, new_channels=[(channel_id, sports_name),])
    
            # обновляем и "локальный глобальный" дикт, ну вот так
            CHANNELS.update({sports_name: channel_id})
            print('Данные по каналам обновлены')
        except Exception as e:
            print('Не удалось записать новый канал в таблицу каналов в БД, для статьи будет использовано значение "-1". Ошибка', e)
            return -1

    return channel_id


# ------- записываем данные по статьям -------

def saving_briefs_art_db(fetched_briefs, db_params, table_name):
    '''
    записываем в БД, что там наскребли из общего канала блогов в очередной раз
    '''
    try:
        conn = psycopg2.connect(**db_params)
        cursor = conn.cursor()
        print(f"Успешное подключение к БД для записи брифов статей в таблицу {table_name}")
        query = f"""
            INSERT INTO {table_name} (
                channel_id, title, url, blog_id, authors_id, published_at, article_id
            )
            VALUES %s
            ON CONFLICT (article_id)
            DO NOTHING
            RETURNING article_id
        """
        inserted_rows = execute_values(cursor, query, fetched_briefs, fetch=True)
        inserted_ids = [row[0] for row in inserted_rows]
        conn.commit()
        print(f"Всего пришло записей: {len(fetched_briefs)}")
        print(f"Вставлено новых записей: {len(inserted_ids)}")
    except Exception as e:
        err_text = traceback.format_exc()
        print(f"Произошла ошибка: {e}.\n Подробнее:\n{err_text}")
        if conn:
            conn.rollback()
        return False
    finally:
        if 'cursor' in locals(): cursor.close()
        if 'conn' in locals(): conn.close()

    return True


# ------- записываем данные по блогам -------

def saving_blogs_data_db(fetched_blog_briefs, db_params, table_name):
    '''
    записываем в БД данные по блогам (да, отдельная табличка для блогов есть)
    СМОТРЮ ХОРОШЕНЬКО, И ДУМАЮ, ЧТО ПОСЛ. ДВЕ ФУНКЦИИ Ж ЛЕГКО ОБЪЕДИНИТЬ...
    '''
    try:
        conn = psycopg2.connect(**db_params)
        cursor = conn.cursor()
        print(f"Успешно подключились к ДБ для записи инфы по блогам в таблицу {table_name}")
        query = f"""
            INSERT INTO {table_name} (
                blog_slug, blog_id, blog_url, blog_name
            )
            VALUES %s
            ON CONFLICT (blog_id)
            DO NOTHING
            RETURNING blog_id;
        """
        inserted_rows = execute_values(cursor, query, fetched_blog_briefs, fetch=True)
        inserted_ids = [row[0] for row in inserted_rows]
        conn.commit()
        print(f"Всего пришло записей: {len(fetched_blog_briefs)}")
        print(f"Вставлено новых записей: {len(inserted_ids)}")
    except Exception as e:
        print(f"Произошла ошибка: {e}")
        if conn:
            conn.rollback()
        return False
    finally:
        if 'cursor' in locals(): cursor.close()
        if 'conn' in locals(): conn.close()

    return True


# ------- записываем данные по авторам -------

def saving_authors_data_db(fetched_authors, db_params, table_name):
    '''
    записываем в БД инфу про авторов (пока просто имя :)
    наконец-то это сделал, пару недель собирался )
    '''
    try:
        conn = psycopg2.connect(**db_params)
        cursor = conn.cursor()
        print(f"Успешное подключение к БД для записи инфы про авторов в таблицу {table_name}")
        query = f"""
            INSERT INTO {table_name} (
                authors_id, name
            )
            VALUES %s
            ON CONFLICT (authors_id)
            DO NOTHING
            RETURNING authors_id;
        """
        inserted_rows = execute_values(cursor, query, fetched_authors, fetch=True)
        inserted_ids = [row[0] for row in inserted_rows]
        conn.commit()
        print(f"Всего пришло записей по авторам: {len(fetched_authors)}")
        print(f"Вставлено новых записей: {len(inserted_ids)}")
    except Exception as e:
        print(f"Произошла ошибка! {e}")
        err_text = traceback.format_exc() # трассировка до ошибки
        print(f"Подробнее:\n{err_text}")
        if conn:
            conn.rollback()
        return False
    finally:
        if 'cursor' in locals(): cursor.close()
        if 'conn' in locals(): conn.close()

    return True


# ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
# --   для скрипта по обработке полных статей   --
# vvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv


# ----- забираем id и урлы статей, по которым нет полной инфы -----

# "базового" урла нам здесь не понадобится - будем забирать урл из БД
# могли бы использовать только id, но так чуть удобнее...

def get_last_n_urls(db_params, table_name, n_articles) -> list:
    '''
    Забираем ещё не обработанные брифы - то есть те, в которых флаг has_full_text
    стоит в фолс
    '''
    print(f'Подключаемся к таблице {table_name}, чтобы забрать {n_articles} записей без полного текста...')
    # апд26.11 всего 1 условие - и мёртвые урлы больше не тревожим ...AND inaccessible = FALSE
    # 17.12 ПОСТАВИЛ УСЛОВИЕ ЗАБИРАТЬ ЗА 2026 ГОД! НЕ ЗАБЫТЬ УБРАТЬ ПОТОМ
    try:
        conn = psycopg2.connect(**db_params)
        cursor = conn.cursor()
        sql_query = f'''
        SELECT article_id, url FROM {table_name}
        WHERE has_full_text = FALSE AND inaccessible = FALSE
            AND published_at >= '2026-01-01'
            --AND authors_id @? '$[*] ? (@ == 1117293763)'
        ORDER BY published_at DESC
        LIMIT {n_articles}
        '''
        cursor.execute(sql_query)
        raw_data = cursor.fetchall()
        print(f'☑ Успешно получено записей: {len(raw_data)}')
    except Exception as e:
        print(f'Не удалось подключиться или выполнить запрос в БД, таблица {table_name}. Ошибка {e}')
        return None
    finally: # при любом исходе - дверь за собой закрываем
        if 'cursor' in locals(): cursor.close()
        if 'conn' in locals(): conn.close()

    return raw_data


# ГЛАВНАЯ ФУНКЦИЯ по забиранию данных для анализа из БД

def GetArticlesData(
        db_params, n=None, date_from = None, date_to = None,
        tb_art_briefs=TB_ARTICLE_BRIEFS, tb_art_content=TB_ARTICLE_CONTENT,
        tb_channels=TB_CHANNELS, add_full_articles=False
        ):
    '''
    Отдаём необх. данные для анализа, можно забирать точное кол-во N, можно
    попросить статьи за указанный диапазон дат вида **год.месяц.день**
    ('2026.10.01'). При вызове без аргументов период == неделя от сегодняшнего дня (сегодня НЕ включ).
    Если указаны даты, то они ВКЛЮЧИТЕЛЬНО.
    date_from - от какой даты...
    date_to - ...и по какую дату нужны статьи
    date_from д.б. МЕНЬШЕ date_to

    Можно выбирать данные либо по посл. N=n, либо за период. Если в аргументах
    указаны и N, и период - приоритет будет за количеством - выдано будет
    N строк из базы, даты статей проигнорируются

    add_full_articles - надо ли включить полные тексты статей
    '''

    conn = psycopg2.connect(**db_params)
    cursor = conn.cursor()

    # поправки в запрос, в зависимости от того, нужен фултекст или нет
    if add_full_articles:
        full_art_text = 'ac.full_text,'
    else:
        full_art_text = ''
        
    # если фильтр - не кол-во статей, то берём данные за диапазон дат
    if n is None:
        # если нач. даты нет, берём данные за ПОСЛЕДНЮЮ НЕДЕЛЮ
            #если будет работать на серв. вне таймзоны UTC+3, вместо date.today() надо вот что:
            # datetime.now(timezone(timedelta(hours=UTC_ZONE))).date()
        # utc_p3 = timezone(timedelta(hours=UTC_ZONE))
        # 13.12 UTC_ZONE - в кэггле задали сразу как таймзону, а не число
        if date_from is None:
            # date_from = (date.today() - timedelta(days=7))
            date_from = datetime.now(UTC_ZONE).date() - timedelta(days=7)

        # если фин. даты нет, то это - сегодня! точн. ВЧЕРА включительно! решил сегодн. дату не включать по дефолту
        if date_to is None:
            date_to = datetime.now(UTC_ZONE).date() - timedelta(days=1)

        # Приводим к типу date, если переданы строки
        try:
            if isinstance(date_from, str):
                date_from = datetime.strptime(date_from, '%Y.%m.%d').date()
            if isinstance(date_to, str):
                date_to = datetime.strptime(date_to, '%Y.%m.%d').date()
        except Exception as e:
            print('Ошибка парсинга дат:', e)

        # Если перепутаны границы диапазона, автоматически меняем их местами
        if date_from > date_to:
            date_from, date_to = date_to, date_from

        # Преобразуем объекты datetime в строку формата 'YYYY-MM-DD'
        date_from_str = date_from.strftime('%Y.%m.%d')
        date_to_str = date_to.strftime('%Y.%m.%d')

        # ВЕРНУЛ НАЗАД, дата за сегодня всё равно сохр. апд20.11 ВАЖНО! заменил between на полуоткрытый интервал, потому что по факту выходила на неделя, а 8 дней! сейчас точные 7, текущий день не считается
        sql_query = f'''
        SELECT ac.article_id, ab.authors_id, ab.title, {full_art_text} ab.published_at, ac.chars_count,
            ac.words_count, ac.images_count, ac.tags, ab.blog_id, ch.channel_name
        FROM {tb_art_content} as ac
        LEFT JOIN {tb_art_briefs} as ab ON ac.article_id = ab.article_id
        LEFT JOIN {tb_channels} as ch ON ab.channel_id = ch.channel_id
        WHERE ab.has_full_text = TRUE
            AND published_at::date BETWEEN %s AND %s;
;
        '''
        cursor.execute(sql_query, (date_from_str, date_to_str))

    # а иначе просто берём последние n статей и на даты не смотрим
    # N.B. в первом варианте мы фильтруем по датам - но реально сорт. по id выдаст правильную
    # картину - потому что иногда всплывают старые статьи под новой датой публикации, а вот id не обманешь.
    # не стал исправлять, всё-таки старые статьи будут набирать +новые голоса - пусть участвуют в стате заново
    else:
        sql_query = f'''
        SELECT ac.article_id, ab.authors_id, ab.title, {full_art_text} ab.published_at, ac.chars_count,
            ac.words_count, ac.images_count, ac.tags, ab.blog_id, ch.channel_name
        FROM {tb_art_content} as ac
        LEFT JOIN {tb_art_briefs} as ab ON ac.article_id = ab.article_id
        LEFT JOIN {tb_channels} as ch ON ab.channel_id = ch.channel_id
        WHERE ab.has_full_text = TRUE
        ORDER BY ac.article_id DESC
        LIMIT {n};
        '''
        cursor.execute(sql_query)

        date_from_str = None
        date_to_str = None

    conn.commit()
    raw_data = cursor.fetchall()

    if 'cursor' in locals(): cursor.close()
    if 'conn' in locals(): conn.close()

    # если дат не было - мы вычисляли их сами. тогда неплохо вернуть их,
    # чтобы код дальше знал период для анализа!
    return raw_data, (date_from_str, date_to_str)


def GetAuthorsNames(id_list, db_params) -> list:
    '''
    принимаем на вход список айдишников авторов,
    возвращаем список их имён
    '''

    conn = psycopg2.connect(**db_params)
    cursor = conn.cursor()
    sql_query = f'''
    SELECT authors_id, name
    FROM authors
    WHERE authors_id = ANY(%s);
    '''

    cursor.execute(sql_query, (id_list, ))
    conn.commit()
    raw_data = cursor.fetchall()

    if 'cursor' in locals(): cursor.close()
    if 'conn' in locals(): conn.close()
    return raw_data


def GetChannelsNames(db_params, channels_tb_name) -> dict:
    '''
    выдаём айди и названия каналов в виде словаря
    (всё, не нужно читать джсон из локального файлика!)
    '''

    conn = psycopg2.connect(**db_params)
    cursor = conn.cursor()

    sql_query = f'''
    SELECT * FROM {channels_tb_name};
    '''
    cursor.execute(sql_query)
    conn.commit()
    channels_dict = dict(cursor.fetchall())

    if 'cursor' in locals(): cursor.close()
    if 'conn' in locals(): conn.close()

    return channels_dict
